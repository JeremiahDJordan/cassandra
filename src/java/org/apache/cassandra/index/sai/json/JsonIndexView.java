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

import java.io.Closeable;
import java.io.IOException;
import java.io.UncheckedIOException;
import java.nio.ByteBuffer;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collections;
import java.util.Comparator;
import java.util.HashMap;
import java.util.IdentityHashMap;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.function.Supplier;

import javax.annotation.Nullable;

import org.apache.cassandra.cql3.ColumnIdentifier;
import org.apache.cassandra.db.BufferDecoratedKey;
import org.apache.cassandra.db.Clustering;
import org.apache.cassandra.db.ColumnFamilyStore;
import org.apache.cassandra.db.DecoratedKey;
import org.apache.cassandra.db.PartitionPosition;
import org.apache.cassandra.db.memtable.Memtable;
import org.apache.cassandra.db.marshal.SetType;
import org.apache.cassandra.db.partitions.Partition;
import org.apache.cassandra.db.rows.Cell;
import org.apache.cassandra.db.rows.Row;
import org.apache.cassandra.dht.AbstractBounds;
import org.apache.cassandra.dht.Bounds;
import org.apache.cassandra.dht.Murmur3Partitioner;
import org.apache.cassandra.index.json.DocumentSource;
import org.apache.cassandra.index.json.RowDocument;
import org.apache.cassandra.index.json.model.EscapedPaths;
import org.apache.cassandra.index.json.model.JsonValue;
import org.apache.cassandra.index.json.search.NamedPartitions;
import org.apache.cassandra.index.json.text.SearchLimit;
import org.apache.cassandra.index.json.text.TextPaths;
import org.apache.cassandra.index.json.text.SearchSteps;
import org.apache.cassandra.index.json.text.TextSegment;
import org.apache.cassandra.index.sai.disk.json.ConditionEstimate;
import org.apache.cassandra.index.sai.disk.json.KeyLookups;
import org.apache.cassandra.index.sai.disk.json.KeyedRows;
import org.apache.cassandra.index.sai.disk.json.MemorySearch;
import org.apache.cassandra.index.sai.disk.json.RowKeyLookUps;
import org.apache.cassandra.index.sai.disk.json.RowKeysReader;
import org.apache.cassandra.index.sai.disk.json.SegmentCondition;
import org.apache.cassandra.index.sai.disk.json.SegmentReader;
import org.apache.cassandra.index.sai.disk.json.TableRows;
import org.apache.cassandra.io.sstable.format.SSTableReader;
import org.apache.cassandra.io.util.Prefetches;
import org.apache.cassandra.io.util.FileUtils;
import org.apache.cassandra.schema.ColumnMetadata;
import org.apache.cassandra.service.reads.sorted.RowKey;
import org.apache.cassandra.utils.ByteBufferUtil;
import org.apache.cassandra.utils.Pair;
import org.apache.lucene.util.SparseFixedBitSet;

/**
 * The segments of the sstables and memtables of one moment. They are open until the view is closed. For one thread.
 * <p>
 * A search leaves out the documents that were replaced by what an sstable or a memtable of its view has, as far as that is known.
 */
final class JsonIndexView implements Closeable
{
    enum Mode
    {
        /** Full search with block and directory prefetching. */
        VALUES,
        /** Row-producing search without initial value-block prefetching. */
        NO_PREFETCH,
        /** The same for a comparison in the background, which can come while a build has some of the segments still to do. */
        COMPARISON,
        /** Whole-index word reads that never check replaced rows or value indexes. */
        TEXTS_ONLY;

        /** Only a search starts the build of a segment that is missing or the comparison of the segments, and waits for that. */
        boolean isOfSearch()
        {
            return this != COMPARISON;
        }
    }

    private final JsonIndexGroup group;
    private final DocumentSource documentSource;
    private final ColumnFamilyStore.RefViewFragment fragment;
    @Nullable
    private SSTableSegments.Snapshot snapshot;
    private final long time;
    final long takenAt;
    private final List<AbstractBounds<PartitionPosition>> ranges;
    private final List<Segment> segments = new ArrayList<>();
    /** The group forgets those of a memtable that was flushed. */
    private final Map<Memtable, MemtableDocuments> documents = new IdentityHashMap<>();
    private final List<Shard> shards = new ArrayList<>();
    private final List<MemorySearch.Shard> searchedShards = new ArrayList<>();
    private final List<SearchedTexts> texts = new ArrayList<>();
    private final Supplier<Prefetches> newPrefetches;
    /** If there is a segment whose files are read through the chunk cache. */
    @Nullable
    private Prefetches prefetches;
    private final Map<DecoratedKey, Long> deletedPartitions;
    @Nullable
    private ComparedRows dividedRows;
    @Nullable
    private SharedRows<SSTableSegment>.View sharedRows;
    private boolean canShareWithOthers;
    /** If it isn't that of the snapshot. */
    @Nullable
    private SharedRows<SSTableSegment>.View ownSharedRows;
    /** Whether a document can have an array or an object at a path, for those that were looked up. */
    private final Map<Pair<String, JsonValue.Kind>, Boolean> containers = new HashMap<>();
    private final Set<Closeable> closedWithThis = Collections.newSetFromMap(new IdentityHashMap<>());

    /**
     * @param time the clock from before the fragment was taken
     * @param takenAt the nanoseconds from before that
     * @param ranges those of the search, which are sorted
     * @param deletedPartitions the times of the deletions of partitions of the ranges that memtables had before the view
     * @param newPrefetches for the reads of the search, called at most once
     */
    JsonIndexView(JsonIndexGroup group, ColumnFamilyStore.RefViewFragment fragment, SSTableSegments.Snapshot snapshot, long time, long takenAt,
                  List<AbstractBounds<PartitionPosition>> ranges, Map<DecoratedKey, Long> deletedPartitions, Supplier<Prefetches> newPrefetches)
    {
        this.newPrefetches = newPrefetches;
        this.deletedPartitions = deletedPartitions;
        this.ranges = ranges;
        this.group = group;
        this.documentSource = group.index.documents();
        this.fragment = fragment;
        this.snapshot = snapshot;
        this.time = time;
        this.takenAt = takenAt;
    }

    /**
     * @param entry from the snapshot taken for this view
     * @param sstable {@code null} if it may not be in the table yet, for a view that only looks at the segments
     * @param ranges those of the view without the single keys that the sstable doesn't have
     */
    void add(SSTableSegments.Snapshot.Entry entry, @Nullable SSTableReader sstable, List<AbstractBounds<PartitionPosition>> ranges)
    {
        if (prefetches == null && entry.segment.segment.isInChunks())
            prefetches = newPrefetches.get();
        segments.add(new Segment(entry.segment, entry.replacers, sstable, ranges));
    }

    /**
     * To be called for the newest memtable first. What an older one has is taken later, so a row that is written to both during a switch isn't in the newer one alone.
     */
    void add(Memtable memtable, MemtableDocuments documents, Mode mode)
    {
        this.documents.put(memtable, documents);
        int shardCount = documents.shards.length;
        int partCount = documents.texts.length;
        SearchedTexts[] parts = new SearchedTexts[partCount];
        List<Shard> shards = new ArrayList<>(shardCount);
        List<MemorySearch.Shard> searchedShards = new ArrayList<>(shardCount);
        for (int i = 0; i < partCount; i++)
        {
            int first = mode == Mode.TEXTS_ONLY ? 0 : MemtableTexts.firstShard(i, shardCount, partCount);
            int count = mode == Mode.TEXTS_ONLY ? 0 : MemtableTexts.firstShard(i + 1, shardCount, partCount) - first;
            parts[i] = new SearchedTexts(documents.texts[i], first, count);
        }
        texts.addAll(0, Arrays.asList(parts));
        for (int i = 0; i < shardCount; i++)
        {
            MemtableDocuments.Shard documentsOfShard = documents.shards[i];
            if (mode == Mode.TEXTS_ONLY)
            {
                checkNotWhole(documentsOfShard.notWhole(), "a memtable");
                continue;
            }
            Shard shard = new Shard(memtable, documentsOfShard);
            shards.add(shard);
            SearchedTexts part = partCount == 0 ? null : parts[MemtableTexts.part(i, shardCount, partCount)];
            MemorySearch.Shard searchedShard = documentsOfShard.forSearch(ranges, shard::isLeftOut, part);
            searchedShards.add(searchedShard);
            shard.end = searchedShard.rowCount();
            if (part != null)
                part.add(i, shard, searchedShard);
            // after the number of the rows that are searched, so it can have later ones
            int[] notWhole = documentsOfShard.notWhole();
            int size = notWhole.length;
            while (size > 0 && notWhole[size - 1] >= shard.end)
                size--;
            shard.notWhole = Arrays.copyOf(notWhole, size);
        }
        this.shards.addAll(0, shards);
        this.searchedShards.addAll(0, searchedShards);
    }

    /**
     * Called when all segments are there.
     *
     * @throws IllegalStateException if too many documents would have to be read for each query
     */
    void complete(Mode mode)
    {
        if (mode == Mode.VALUES)
            askForInit(true);
        for (Segment segment : segments)
            checkNotWhole(segment.segment.notWhole, segment.segment.descriptor);
        for (Shard shard : shards)
            checkNotWhole(shard.notWhole, "a memtable");
        if (mode == Mode.TEXTS_ONLY)
            return;
        if (documentSource.areMerged())
        {
            // only a later document of the same memtable has all of the one before
            for (Shard shard : shards)
                shard.take(shard.documents.replaced, shard.memtable);
            return;
        }
        takeReplaced();
        for (Shard shard : shards)
            shard.takeReplaced();
    }

    /**
     * @return null when it is unsafe to leave out rows without a read
     */
    @Nullable
    ComparedRows compare(SearchLimit work) throws IOException
    {
        return compare(new VersionPairs.Budget(work, Long.MAX_VALUE));
    }

    @Nullable
    ComparedRows compare(VersionPairs.Budget budget) throws IOException
    {
        for (Shard shard : shards)
            if (shard.documents.hasFailed)
                return null;
        if (group.cfs.metadata().comparator.size() != 0 || !snapshot.covers(fragment.sstables))
            return null;
        return group.comparisons.compare(this, snapshot, budget);
    }

    @Nullable
    String reasonToRead()
    {
        for (Shard shard : shards)
            if (shard.documents.hasFailed)
                return "a memtable write failed during indexing";
        for (Segment segment : segments)
        {
            SSTableReader.OpenReason reason = segment.sstable.openReason;
            if (reason != SSTableReader.OpenReason.NORMAL && reason != SSTableReader.OpenReason.METADATA_CHANGE ||
                segment.sstable.getDataFileSliceDescriptor().exists())
                return "an SSTable is open in part";
        }
        return null;
    }

    /**
     * To be called for merged documents, of which each source can have a part, when the view has its segments.
     *
     * @return false if the view can't be searched, as two of its segments weren't compared yet
     */
    boolean findSharedRows(Mode mode, SearchLimit work)
    {
        work.spend(0);
        List<SSTableSegment> searched = new ArrayList<>(segments.size());
        for (Segment segment : segments)
            searched.add(segment.segment);
        sharedRows = snapshot.shared(group.segments, searched);
        canShareWithOthers = sharedRows != null && !snapshot.covers(fragment.sstables);
        if (sharedRows != null)
            return true;
        // those that this search needs can be compared already
        sharedRows = ownSharedRows = group.segments.sharedRows.view(searched);
        if (sharedRows != null)
            return true;
        // it would take too much of a search, and be lost with it. What isn't a search is started by the end of the comparison
        if (mode.isOfSearch())
        {
            group.segments.want(searched);
            group.compareInBackground();
        }
        return false;
    }

    /**
     * To be called after {@link #findSharedRows}, before the search begins.
     *
     * @return false if the view can't be searched, as not all rows of its memtables could be compared
     */
    boolean findDividedRows(Mode mode, SearchLimit work)
    {
        for (Shard shard : shards)
        {
            // a flush reads the rows that couldn't be added
            if (shard.documents.hasFailed)
                return false;
        }
        try
        {
            dividedRows = group.comparisons.compareMemtables(this, mode.isOfSearch(), work);
        }
        catch (IOException e)
        {
            throw new UncheckedIOException(e);
        }
        return dividedRows != null;
    }

    /**
     * @return {@code null} for documents that aren't merged
     */
    @Nullable
    ComparedRows dividedRows()
    {
        return dividedRows;
    }

    /**
     * @return as {@link #dividedRows}, for the segments. Open as long as this view
     */
    @Nullable
    SharedRows<SSTableSegment>.View sharedRows()
    {
        return sharedRows;
    }

    /**
     * @return whether {@link #sharedRows} can have rows that are only shared with SSTables that came after those of this view
     */
    boolean canShareWithOthers()
    {
        return canShareWithOthers;
    }

    private void takeReplaced()
    {
        int size = segments.size();
        Map<SSTableSegment, Segment> bySegment = null;
        if (size > 1)
        {
            for (int i = 0; i < size; i++)
            {
                if (segments.get(i).replacers.length > 0)
                {
                    bySegment = new IdentityHashMap<>(size * 2);
                    for (int j = 0; j < size; j++)
                        bySegment.put(segments.get(j).segment, segments.get(j));
                    break;
                }
            }
        }
        for (int i = 0; i < size; i++)
            segments.get(i).takeReplaced(bySegment);
    }

    /**
     * Asks for the directory (and value blocks when {@code withBlocks}) of each in-range segment if it fits in half the budget.
     */
    private void askForInit(boolean withBlocks)
    {
        if (prefetches == null)
            return;
        long bytes = 0;
        for (Segment segment : segments)
        {
            if (segment.isInRanges())
                bytes += (withBlocks ? segment.reader.bytesOfBlocks() : 0) + segment.segment.keys.bytesOfDirectory();
        }
        if (bytes > prefetches.available() / 2)
            return;
        for (Segment segment : segments)
        {
            if (!segment.isInRanges())
                continue;
            if (withBlocks)
                segment.reader.askForBlocks();
            segment.segment.keys.askForDirectory(prefetches);
        }
        prefetches.start();
    }

    /**
     * Loads the pages with the keys of rows in several segments, before the first of them is read.
     *
     * @param rows of each segment, at least one
     */
    void askForKeys(List<Segment> inputs, List<int[]> rows, SearchLimit work) throws IOException
    {
        // a single one is read at once anyway
        if (!isAsking() || inputs.isEmpty() || inputs.size() == 1 && rows.get(0).length == 1)
            return;
        int[] counts = new int[inputs.size()];
        for (int i = 0; i < counts.length; i++)
            counts[i] = rows.get(i).length;
        RowKeyLookUps.loadTokens(inputs, prefetches, rows, counts, work);
    }

    /**
     * Asks for the rows of all segments at which their ranges start and end, before the first of them is looked for.
     */
    void askForEdges(SearchLimit work) throws IOException
    {
        if (!isAsking())
            return;
        List<Segment> unknown = new ArrayList<>(segments.size());
        for (int i = 0; i < segments.size(); i++)
        {
            if (segments.get(i).runs == null)
                unknown.add(segments.get(i));
        }
        if (unknown.isEmpty())
            return;
        askForInit(false);
        askForEdges(unknown, work);
    }

    /**
     * The same for some of the segments, without the entries of all their pages.
     */
    void askForEdges(List<Segment> inputs, SearchLimit work) throws IOException
    {
        if (!isAsking())
            return;
        List<Segment> searched = new ArrayList<>();
        List<AbstractBounds<PartitionPosition>> of = new ArrayList<>();
        for (Segment segment : inputs)
        {
            if (segment.runs != null)
                continue;
            for (AbstractBounds<PartitionPosition> range : segment.ranges)
            {
                searched.add(segment);
                of.add(range);
            }
        }
        load(2 * of.size(), i -> {
            if (i % 2 == 0)
                searched.get(i / 2).firstRow(of.get(i / 2));
            else
                searched.get(i / 2).endRow(of.get(i / 2));
        }, work);
    }

    /**
     * Looks in all of the segments at once for the row with the key or the one after it.
     */
    void askForFirstRowAfter(List<Segment> inputs, RowKey key, SearchLimit work) throws IOException
    {
        if (isAsking())
            load(inputs.size(), i -> inputs.get(i).firstRowAfter(key), work);
    }

    /**
     * @param count how many look-ups there are in the row keys of the segments
     */
    void lookUp(int count, RowKeyLookUps.LookUp lookUp, SearchLimit work) throws IOException
    {
        RowKeyLookUps.run(segments, prefetches, count, lookUp, work);
    }

    private void load(int count, RowKeyLookUps.LookUp lookUp, SearchLimit work) throws IOException
    {
        RowKeyLookUps.load(segments, prefetches, count, lookUp, work);
    }

    /**
     * @return whether the searches of several segments should ask for what they read before the first of them reads it
     */
    boolean isAsking()
    {
        return prefetches != null;
    }

    /**
     * Opens the words of all segments, and asks for what is read for that in all of them at once.
     *
     * @return for each segment its words, or {@code null} if it has none
     */
    List<TextSegment> openTexts(SearchLimit work) throws IOException
    {
        for (Segment segment : segments)
        {
            work.spend(0);
            segment.reader.askForText();
        }
        start();
        List<TextSegment> texts = new ArrayList<>(segments.size());
        for (Segment segment : segments)
        {
            work.spend(0);
            texts.add(segment.reader.text());
        }
        return texts;
    }

    void start()
    {
        if (prefetches != null)
            prefetches.start();
    }

    private void checkNotWhole(int[] rows, Object owner)
    {
        if (rows.length > SegmentReader.MAX_NOT_WHOLE)
            throw new IllegalStateException("More than " + SegmentReader.MAX_NOT_WHOLE + " documents in " + owner + " are over the limits of the JSON index on " + documentSource.name()
                                            + " and not indexed whole, too many to read them for a query. Those that were replaced or deleted count until they are compacted");
    }

    /**
     * @return whether a memtable has a deletion of the partition for all that the sstable has of it
     */
    boolean isDeletedIn(SSTableReader sstable, DecoratedKey key)
    {
        Long deletion = deletedPartitions.get(key);
        return deletion != null && deletion >= sstable.getMaxTimestamp();
    }

    /**
     * @param ranges sorted
     * @return whether one of the ranges has the key
     */
    static boolean isIn(List<AbstractBounds<PartitionPosition>> ranges, DecoratedKey key)
    {
        return RowKey.rangeOf(ranges, key) >= 0;
    }

    boolean isInRanges(DecoratedKey key)
    {
        return isIn(ranges, key);
    }

    /**
     * @param segments with {@link EscapedPaths#ANY} for the elements of arrays on the way
     * @param kind of an array or an object
     * @return whether a document can have one there
     */
    boolean hasContainer(List<String> segments, JsonValue.Kind kind, SearchLimit work)
    {
        List<KeyPath> paths = KeyPath.of(EscapedPaths.join(segments), segments);
        for (KeyPath path : paths)
        {
            if (containers.computeIfAbsent(Pair.create(path.path, kind), container -> hasContainer(container.left, kind, work)))
                return true;
        }
        // too many to look up
        return paths.isEmpty();
    }

    private boolean hasContainer(String path, JsonValue.Kind kind, SearchLimit work)
    {
        SegmentCondition isOfKind = SegmentCondition.isContainerOfKind(path, kind);
        try
        {
            if (!segments.isEmpty())
            {
                List<SegmentReader> readers = new ArrayList<>(segments.size());
                for (Segment segment : segments)
                    readers.add(segment.reader);
                KeyLookups.askForConditions(readers, List.of(isOfKind), work);
            }
            for (Segment segment : segments)
            {
                work.spend(SearchSteps.lookedUp(1));
                if (ConditionEstimate.of(segment.reader, isOfKind).share > 0)
                    return true;
            }
            for (int i = 0; i < shards.size(); i++)
            {
                work.spend(SearchSteps.LOOKUP_IN_MEMORY);
                if (ConditionEstimate.of(searchedShard(i), isOfKind).share > 0)
                    return true;
            }
            return false;
        }
        catch (IOException e)
        {
            throw new UncheckedIOException(e);
        }
    }

    /**
     * @return whether the bounds overlap those of all ranges together
     */
    boolean canHaveRowsIn(AbstractBounds<PartitionPosition> bounds)
    {
        PartitionPosition first = ranges.get(0).left;
        PartitionPosition last = ranges.get(ranges.size() - 1).right;
        return (last.isMinimum() || bounds.left.compareTo(last) <= 0) && (first.isMinimum() || bounds.right.compareTo(first) >= 0);
    }

    /**
     * Charges the pages of row keys that were opened since the last call. An order goes to another one for nearly each of its entries.
     */
    void spendOnKeyPages(SearchLimit work)
    {
        for (int i = 0; i < segments.size(); i++)
            segments.get(i).spendOnKeyPages(work);
    }

    List<Segment> segments()
    {
        return segments;
    }

    /**
     * @return how many keys are looked up for the conditions in the largest segment, or in a shard if there is none
     */
    long lookups(List<SegmentCondition> conditions)
    {
        int rows = 0;
        for (Segment segment : segments)
            rows = Math.max(rows, segment.rowCount());
        long lookups = 0;
        for (SegmentCondition condition : conditions)
            lookups += rows == 0 ? condition.lookups() : condition.lookupsIn(rows);
        return lookups;
    }

    /**
     * @param column as a path
     */
    boolean isKeyColumn(String column)
    {
        ColumnMetadata found = group.cfs.metadata().getColumn(ColumnIdentifier.getInterned(EscapedPaths.split(column).get(0), true));
        return found != null && found.isPrimaryKeyColumn();
    }

    /**
     * The smallest time is that of an expiring cell or of a tombstone, so this can be true for nothing.
     *
     * @return whether cells can have expired that were live when they were indexed
     */
    boolean canHaveExpired(long nowInSec)
    {
        return canHaveExpiredInMemory(nowInSec) || canHaveExpiredOnDisk(nowInSec);
    }

    boolean canHaveExpiredOnDisk(long nowInSec)
    {
        for (Segment segment : segments)
        {
            if (canHaveExpired(segment, nowInSec))
                return true;
        }
        return false;
    }

    /**
     * A write during the search can change it, which doesn't matter for what the view has.
     */
    boolean canHaveExpiredInMemory(long nowInSec)
    {
        for (Memtable memtable : fragment.memtables)
        {
            if (memtable.hasExpiringData() && memtable.getMinLocalDeletionTime() <= nowInSec)
                return true;
        }
        return false;
    }

    static boolean canHaveExpired(Segment segment, long nowInSec)
    {
        return segment.sstable != null && segment.sstable.getMaxTTL() != Cell.NO_TTL && segment.sstable.getMinLocalDeletionTime() <= nowInSec;
    }

    /**
     * @param column as a path
     * @return whether a write can add elements and leave the others
     */
    boolean isSet(String column)
    {
        ColumnMetadata found = group.cfs.metadata().getColumn(ColumnIdentifier.getInterned(EscapedPaths.split(column).get(0), true));
        return found != null && found.type instanceof SetType && found.type.isMultiCell();
    }

    /**
     * @param column as a path
     * @return whether each write replaces all of it
     */
    boolean isWrittenWhole(String column)
    {
        ColumnMetadata found = group.cfs.metadata().getColumn(ColumnIdentifier.getInterned(EscapedPaths.split(column).get(0), true));
        return found != null && !found.type.isMultiCell();
    }

    @Nullable
    TextPaths textPaths()
    {
        return group.index.textPaths();
    }

    DocumentSource documents()
    {
        return documentSource;
    }

    List<AbstractBounds<PartitionPosition>> ranges()
    {
        return ranges;
    }

    /**
     * @param others ascending, as the rows
     */
    private static int without(int[] rows, int size, int[] others)
    {
        int kept = 0;
        for (int i = 0; i < size; i++)
        {
            int row = rows[i];
            rows[kept] = row;
            kept += Arrays.binarySearch(others, row) < 0 ? 1 : 0;
        }
        return kept;
    }

    List<Shard> shards()
    {
        return shards;
    }

    /**
     * @return the words of the memtables, none if no path is analyzed
     */
    List<SearchedTexts> texts()
    {
        return texts;
    }

    /**
     * @param shard its position in {@link #shards}
     */
    MemorySearch.Shard searchedShard(int shard)
    {
        return searchedShards.get(shard);
    }

    /**
     * @return what loads ahead for the search, {@code null} if its files are mapped
     */
    @Nullable
    Prefetches prefetches()
    {
        return prefetches;
    }

    /**
     * @return a search whose results have the positions of {@link #shards}
     */
    MemorySearch memory()
    {
        return new MemorySearch(searchedShards);
    }

    /**
     * For something that a search needs until its end.
     */
    void closeWithThis(Closeable closeable)
    {
        closedWithThis.add(closeable);
    }

    /**
     * To be called when it was closed before.
     */
    void closeNoMore(Closeable closeable)
    {
        closedWithThis.remove(closeable);
    }

    @Override
    public void close()
    {
        FileUtils.closeQuietly(new ArrayList<>(closedWithThis));
        if (prefetches != null)
            prefetches.close();
        for (Segment segment : segments)
            segment.close();
        segments.clear();
        if (ownSharedRows != null)
            ownSharedRows.close();
        ownSharedRows = null;
        if (snapshot != null)
        {
            snapshot.release();
            snapshot = null;
        }
        fragment.close();
    }

    /**
     * @return {@code null} if nothing has been written to the index of the memtable
     */
    @Nullable
    private MemtableDocuments documentsOf(Memtable memtable)
    {
        MemtableDocuments ofView = documents.get(memtable);
        return ofView != null ? ofView : group.existingDocuments(memtable);
    }

    /**
     * @return whether a memtable has or had a document with the key
     */
    boolean isInMemory(RowKey key)
    {
        for (Memtable memtable : fragment.memtables)
        {
            MemtableDocuments documents = documentsOf(memtable);
            if (documents != null && documents.shard(key.partitionKey).hasDocument(key))
                return true;
        }
        return false;
    }

    /**
     * @return a memtable of the view with a newer document or a deletion, which the searches of later views find
     */
    @Nullable
    Memtable newerInMemtables(RowKey key, long timestamp)
    {
        // a newer part of a row doesn't take the place of the others
        if (documentSource.areMerged())
            return null;
        Clustering<?> clustering = null;
        for (Memtable memtable : fragment.memtables)
        {
            Partition partition = memtable.getPartition(key.partitionKey);
            if (partition == null)
                continue;
            if (clustering == null)
                clustering = key.clustering(memtable.metadata().comparator);
            if (hides(partition, clustering, timestamp))
                // the index can lack the document that the memtable has already
                return isComplete(memtable, key.partitionKey) ? memtable : null;
        }
        return null;
    }

    /**
     * @return whether a memtable has a deletion or a newer document in the place of this one. Not if that document was written
     * after the view was taken, as the search doesn't find it
     */
    boolean isReplacedInMemtables(RowKey key, long timestamp)
    {
        Memtable newer = newerInMemtables(key, timestamp);
        if (newer == null)
            return false;
        MemtableDocuments.Shard shard = documentsOf(newer).shard(key.partitionKey);
        return shard.lastRow(key) < searchedRows(shard);
    }

    /**
     * @return false if the row can have been written after the view was taken
     */
    boolean hasNewest(RowKey key)
    {
        Set<Memtable> memtables = Collections.newSetFromMap(new IdentityHashMap<>());
        for (Memtable memtable : fragment.memtables)
            memtables.add(memtable);
        boolean isAnyLive = false;
        for (Memtable live : group.cfs.getTracker().getView().getAllMemtables())
            isAnyLive |= !memtables.add(live);
        // else one that is newer than all of these can have been flushed
        if (!isAnyLive)
            return false;
        for (Memtable memtable : memtables)
        {
            if (memtable.getPartition(key.partitionKey) == null)
                continue;
            if (!isComplete(memtable, key.partitionKey))
                return false;
            MemtableDocuments.Shard shard = documentsOf(memtable).shard(key.partitionKey);
            if (shard.lastRow(key) >= searchedRows(shard))
                return false;
        }
        return true;
    }

    private int searchedRows(MemtableDocuments.Shard documents)
    {
        for (int i = 0; i < shards.size(); i++)
        {
            if (shards.get(i).documents == documents)
                return searchedShards.get(i).rowCount();
        }
        return 0;
    }

    /**
     * @return whether the index has all documents that a read of the partition has found in the memtable
     */
    private boolean isComplete(Memtable memtable, DecoratedKey partitionKey)
    {
        MemtableDocuments documents = documentsOf(memtable);
        return documents != null && documents.shard(partitionKey).isComplete();
    }

    private boolean hides(Partition partition, Clustering<?> clustering, long timestamp)
    {
        if (partition.partitionLevelDeletion().deletes(timestamp))
            return true;
        Row row = partition.getRow(clustering);
        if (row == null)
            return false;
        RowDocument document = documentSource.documentOf(partition.partitionKey(), row);
        return row.deletion().time().deletes(timestamp)
               || document != null && (document.timestamp() > timestamp || document.isDeletion() && document.timestamp() == timestamp);
    }

    /**
     * A segment on disk or in memory that has a hit.
     */
    interface Source
    {
        RowKey rowKey(int row) throws IOException;

        /**
         * @return the last row of the search with the key, or -1
         */
        int find(RowKey key) throws IOException;

        long timestamp(int row) throws IOException;

        /**
         * @return the least write time of anything that the source has of the row
         */
        long oldestTimestamp(int row) throws IOException;

        long hash(int row) throws IOException;

        /**
         * @return whether another segment of the view has a newer document or a deletion, so that the row needn't be read to find that out
         */
        default boolean isReplaced(int row, RowKey key, long timestamp, SearchLimit work) throws IOException
        {
            return false;
        }

        /**
         * Called when the row was read and doesn't have the document that the segment has.
         */
        void rejected(int row, RowKey key, long timestamp) throws IOException;
    }

    /**
     * A segment on disk with a reader of its keys.
     */
    final class Segment implements Source, TableRows, Closeable
    {
        private static final int ROWS_FOR_ONE_COMBINED = 32;
        /** Of a deleted partition with fewer rows, those that match are read. */
        private static final int MIN_DELETED_ROWS = 64;

        final SSTableSegment segment;
        /** Precomputed segments in the snapshot that can replace rows of this one. */
        private final SSTableSegment[] replacers;
        /** Of the segment, for this search. */
        final SegmentReader reader;
        @Nullable
        private final SSTableReader sstable;
        /** Those of the view without the single keys that the sstable doesn't have. */
        final List<AbstractBounds<PartitionPosition>> ranges;
        /** {@code null} until they are looked for. */
        @Nullable
        private int[] runs;
        private final RowKeysReader.Cursor keys;
        private final List<SparseFixedBitSet> replacedBySSTables = new ArrayList<>();
        private final List<DeadRows> replacedByMemtables = new ArrayList<>();
        /** The segments of the view that may have newer documents. */
        private final List<Segment> notCompared = new ArrayList<>();
        /** Last seen value of {@link SSTableSegment#comparisons()}. */
        private int seenComparisons;
        /** How many rows were looked for in the sets of those that sstables replace. */
        private long tested;

        private Segment(SSTableSegment segment, SSTableSegment[] replacers, @Nullable SSTableReader sstable, List<AbstractBounds<PartitionPosition>> ranges)
        {
            this.segment = segment;
            this.replacers = replacers;
            this.reader = segment.segment.forSearch(prefetches);
            this.sstable = sstable;
            this.ranges = ranges;
            this.keys = segment.keys.cursor();
        }

        private void takeReplaced(@Nullable Map<SSTableSegment, Segment> bySegment)
        {
            seenComparisons = segment.comparisons();
            if (bySegment != null)
            {
                for (SSTableSegment replacer : replacers)
                {
                    Segment other = bySegment.get(replacer);
                    if (other == null)
                        continue;
                    SparseFixedBitSet replaced = segment.replacedBy(replacer);
                    if (replaced == null)
                        notCompared.add(other);
                    else if (replaced != SSTableSegment.NO_ROWS)
                        replacedBySSTables.add(replaced);
                }
                if (replacedBySSTables.size() > 1)
                    replaceSets(segment.combined(replacedBySSTables));
            }
            if (!segment.replacedByMemtable.isEmpty())
            {
                for (Memtable memtable : fragment.memtables)
                {
                    DeadRows replaced = segment.replacedByMemtable.get(memtable);
                    if (replaced != null)
                        replacedByMemtables.add(replaced);
                }
            }
        }

        @Override
        public void rejected(int row, RowKey key, long timestamp) throws IOException
        {
            Memtable newer = newerInMemtables(key, timestamp);
            if (newer != null)
                group.mark(segment.replacedByMemtable, newer, row);
        }

        @Override
        public boolean isReplaced(int row, RowKey key, long timestamp, SearchLimit work) throws IOException
        {
            if (documentSource.areMerged())
                return false;
            takeCompared();
            // a comparison can have come after the search that has found the row
            if (isReplacedBySSTables(row))
                return true;
            for (int i = 0; i < notCompared.size(); i++)
            {
                Segment other = notCompared.get(i);
                if (other.sstable.getMaxTimestamp() < timestamp)
                    continue;
                boolean hasPartition = other.mayContain(key.partitionKey);
                int newer = hasPartition ? other.keys.find(key.partitionKey.getToken().getLongValue(), key.partitionKey.getKey(), key.clusteringBytes()) : -1;
                // the filter of the sstable only knows partitions, so a page was read for a row that isn't there
                boolean isRefused = newer < 0 && !(hasPartition && key.clusteringBytes().hasRemaining());
                work.spend(isRefused ? SearchSteps.ROW_TESTED : SearchSteps.LOOKUP);
                boolean isReplaced = newer >= 0 && KeyedRows.hides(other.keys.timestamp(newer), other.keys.hash(newer), timestamp) || hasPartition && other.deletesPartition(key.partitionKey, timestamp);
                countLookup(other, isReplaced ? SSTableSegment.COMPARED_PER_REPLACED_ROW : isRefused ? SSTableSegment.COMPARED_PER_REFUSED_KEY : SSTableSegment.COMPARED_PER_FOUND_KEY);
                if (isReplaced)
                    return true;
            }
            return false;
        }

        private boolean isReplacedBySSTables(int row)
        {
            for (int i = 0; i < replacedBySSTables.size(); i++)
            {
                if (replacedBySSTables.get(i).get(row))
                    return true;
            }
            return false;
        }

        /**
         * Takes over what another thread has found out since the last row.
         */
        private void takeCompared()
        {
            if (notCompared.isEmpty())
                return;
            int current = segment.comparisons();
            if (current == seenComparisons)
                return;
            seenComparisons = current;
            for (int i = notCompared.size() - 1; i >= 0; i--)
            {
                SparseFixedBitSet replaced = segment.foundReplacedBy(notCompared.get(i).segment);
                if (replaced == null)
                    continue;
                notCompared.remove(i);
                if (replaced != SSTableSegment.NO_ROWS)
                    replacedBySSTables.add(replaced);
            }
        }

        /**
         * Lets all rows be found that the other one replaces when the look-ups have cost as much. That there are none is worth to know, too. It is done in the
         * background, as it can take longer than a query has. Until then queries go on with look-ups.
         */
        private void countLookup(Segment other, int rows) throws IOException
        {
            // later searches don't have both
            if (segment.isRemoved || other.segment.isRemoved)
                return;
            SSTableSegment.Pair pair = segment.pairWith(other.segment);
            if (segment.startComparison(other.segment, pair, rows))
                group.compareInBackground(segment, other.segment, pair);
        }

        boolean isInRanges()
        {
            for (AbstractBounds<PartitionPosition> range : ranges)
            {
                if (segment.overlaps(range))
                    return true;
            }
            return false;
        }

        int rowCount()
        {
            return segment.keys.rowCount();
        }

        @Override
        public int takeOpenedPages()
        {
            return keys.takeOpenedPages();
        }

        @Override
        public void setWaiting(boolean isWaiting)
        {
            keys.setWaiting(isWaiting);
        }

        /**
         * Fast when it is asked for one key after the other in their order.
         *
         * @return the row of the key, or -1
         */
        @Override
        public int find(RowKey key) throws IOException
        {
            return mayContain(key.partitionKey) ? findInKeys(key) : -1;
        }

        /**
         * The same for a key that the Bloom filter doesn't rule out.
         */
        int findInKeys(RowKey key) throws IOException
        {
            return keys.find(key.partitionKey.getToken().getLongValue(), key.partitionKey.getKey(), key.clusteringBytes());
        }

        /**
         * @return whether the segment has a deletion of the partition that takes a document with the write time away
         */
        private boolean deletesPartition(DecoratedKey key, long timestamp) throws IOException
        {
            return segment.keys.hasDeletions() && keys.partitionDeletion(key.getToken().getLongValue(), key.getKey()) >= timestamp;
        }

        boolean mayContain(DecoratedKey key)
        {
            // the bounds of the sstable can move while it is replaced, unlike those of the segment
            return segment.isInBounds(key.getToken().getLongValue()) && (sstable == null || sstable.mayContainAssumingKeyIsInRange(key));
        }

        /**
         * @return for each run of rows in the ranges, which are sorted, the first row and the one after the last. Must not be changed
         */
        int[] rowsIn(ColumnFamilyStore cfs, SearchLimit work) throws IOException
        {
            if (runs == null)
                runs = findRows(cfs, work);
            return runs;
        }

        int[] rowsIn(SearchLimit work) throws IOException
        {
            return rowsIn(group.cfs, work);
        }

        boolean mayHavePurgedDeletions()
        {
            return group.isCompacted(segment.descriptor) || sstable.isMarkedCompacted();
        }

        void spendOnKeyPages(SearchLimit work)
        {
            int opened = takeOpenedPages();
            if (opened > 0)
                work.spendOnKeys(SearchSteps.lookedUp(opened, SearchSteps.KEY_PAGE));
        }

        private int[] findRows(ColumnFamilyStore cfs, SearchLimit work) throws IOException
        {
            int[] runs = new int[2 * ranges.size()];
            int size = 0;
            for (AbstractBounds<PartitionPosition> range : ranges)
            {
                if (!segment.overlaps(range))
                    continue;
                work.spendOnKeys(2 * SearchSteps.LOOKUP_IN_ORDER);
                int first = firstRow(range);
                int end = endRow(range);
                spendOnKeyPages(work);
                if (first >= end)
                    continue;
                if (size > 0 && runs[size - 1] == first)
                {
                    runs[size - 1] = end;
                    continue;
                }
                runs[size++] = first;
                runs[size++] = end;
            }
            runs = Arrays.copyOf(runs, size);
            return size == 0 || NamedPartitions.areNamed(ranges) ? runs : withoutDeletedPartitions(runs, work);
        }

        /**
         * A search would read each of these rows to find out that it was deleted.
         */
        private int[] withoutDeletedPartitions(int[] runs, SearchLimit work) throws IOException
        {
            List<int[]> deleted = new ArrayList<>();
            for (DecoratedKey key : deletedPartitions.keySet())
            {
                if (!isIn(ranges, key) || !isDeletedIn(sstable, key))
                    continue;
                int[] rows = segment.rowsOfDeleted(key);
                if (rows == null)
                {
                    work.spendOnKeys(SearchSteps.lookedUp(1, SearchSteps.KEY_IN_SSTABLE));
                    if (!mayContain(key))
                        continue;
                    rows = findPartition(key, work);
                    segment.setRowsOfDeleted(key, rows[0], rows[1]);
                }
                if (rows[1] > 0)
                    deleted.add(rows);
            }
            if (deleted.isEmpty())
                return runs;
            deleted.sort(Comparator.comparingInt(rows -> rows[0]));
            int[] left = new int[runs.length + 2 * deleted.size()];
            int size = 0;
            for (int i = 0; i < runs.length; i += 2)
            {
                int first = runs[i];
                for (int[] rows : deleted)
                {
                    if (rows[1] <= first || rows[0] >= runs[i + 1])
                        continue;
                    if (rows[0] > first)
                    {
                        left[size++] = first;
                        left[size++] = rows[0];
                    }
                    first = rows[1];
                }
                if (first < runs[i + 1])
                {
                    left[size++] = first;
                    left[size++] = runs[i + 1];
                }
            }
            return Arrays.copyOf(left, size);
        }

        private int[] findPartition(DecoratedKey key, SearchLimit work) throws IOException
        {
            AbstractBounds<PartitionPosition> range = new Bounds<>(key, key);
            work.spendOnKeys(2 * SearchSteps.LOOKUP_IN_ORDER);
            int first = firstRow(range);
            int end = endRow(range);
            spendOnKeyPages(work);
            return end - first < MIN_DELETED_ROWS ? new int[2] : new int[]{ first, end };
        }

        /**
         * @param runs as {@link #rowsIn} gives them
         * @return the rows of the runs, without those that aren't indexed whole
         */
        int[] rowsOf(int[] runs)
        {
            int count = 0;
            for (int i = 0; i < runs.length; i += 2)
                count += runs[i + 1] - runs[i];
            int[] rows = new int[count];
            int size = 0;
            for (int i = 0; i < runs.length; i += 2)
            {
                for (int row = runs[i]; row < runs[i + 1]; row++)
                    rows[size++] = row;
            }
            return segment.notWhole.length == 0 ? rows : Arrays.copyOf(rows, without(rows, size, segment.notWhole));
        }

        @Override
        public long hash(int row) throws IOException
        {
            return keys.hash(row);
        }

        @Override
        public long timestamp(int row) throws IOException
        {
            return keys.timestamp(row);
        }

        @Override
        public long oldestTimestamp(int row) throws IOException
        {
            return keys.oldestTimestamp(row);
        }

        long minTimestamp()
        {
            return sstable == null ? Long.MIN_VALUE : sstable.getMinTimestamp();
        }

        long maxTimestamp()
        {
            return sstable == null ? Long.MAX_VALUE : sstable.getMaxTimestamp();
        }

        /**
         * @return whether there are rows without a document
         */
        boolean hasDeletions()
        {
            return reader.documents() < rowCount();
        }

        private DecoratedKey decoratedKey(int row) throws IOException
        {
            return new BufferDecoratedKey(new Murmur3Partitioner.LongToken(keys.token(row)), keys.key(row));
        }

        @Override
        public RowKey rowKey(int row) throws IOException
        {
            DecoratedKey partitionKey = decoratedKey(row);
            ByteBuffer clustering = keys.clustering(row);
            return clustering.hasRemaining() ? RowKey.ofBytes(partitionKey, ByteBufferUtil.getArray(clustering)) : RowKey.of(partitionKey);
        }

        /**
         * @return the first row of a range, or the row after its last one if there is none
         */
        int firstRow(AbstractBounds<PartitionPosition> range) throws IOException
        {
            return range.left.isMinimum() ? 0 : firstRow(range.left, !range.inclusiveLeft());
        }

        /**
         * @return the row after the last one of a range
         */
        int endRow(AbstractBounds<PartitionPosition> range) throws IOException
        {
            return range.right.isMinimum() ? rowCount() : firstRow(range.right, range.inclusiveRight());
        }

        /**
         * @param isAfter whether to leave out the rows of the position itself if it is a key
         */
        private int firstRow(PartitionPosition position, boolean isAfter) throws IOException
        {
            long token = position.getToken().getLongValue();
            if (position.kind() == PartitionPosition.Kind.ROW_KEY)
            {
                ByteBuffer key = ((DecoratedKey) position).getKey();
                return isAfter ? keys.firstRowAfter(token, key, null) : keys.firstRowFrom(token, key, null);
            }
            return position.kind() == PartitionPosition.Kind.MAX_BOUND ? keys.firstRowAfter(token, null, null) : keys.firstRowFrom(token, null, null);
        }

        @Override
        public long token(int row) throws IOException
        {
            return keys.token(row);
        }

        @Override
        public long tokenBefore(int row) throws IOException
        {
            return keys.tokenBefore(row);
        }

        @Override
        public ByteBuffer key(int row) throws IOException
        {
            return keys.key(row);
        }

        @Override
        public int firstRowAfter(long token, @Nullable ByteBuffer key) throws IOException
        {
            return keys.firstRowAfter(token, key, null);
        }

        @Override
        public int firstRowAfter(long token, @Nullable ByteBuffer key, @Nullable ByteBuffer clustering) throws IOException
        {
            return keys.firstRowAfter(token, key, clustering);
        }

        int firstRowAfter(RowKey key) throws IOException
        {
            return firstRowAfter(key.partitionKey.getToken().getLongValue(), key.partitionKey.getKey(), key.clusteringBytes());
        }

        @Override
        public ByteBuffer clustering(int row) throws IOException
        {
            return keys.clustering(row);
        }

        private void replaceSets(@Nullable SparseFixedBitSet all)
        {
            if (all == null)
                return;
            replacedBySSTables.clear();
            replacedBySSTables.add(all);
        }

        /**
         * @return the rows of the documents that aren't indexed whole, which no search finds, without those that are replaced
         */
        int[] notWhole()
        {
            if (segment.notWhole.length == 0)
                return segment.notWhole;
            int[] rows = segment.notWhole.clone();
            return Arrays.copyOf(rows, withoutReplaced(rows, rows.length));
        }

        @Override
        public int withoutDead(int[] rows, int size)
        {
            if (segment.notWhole.length > 0)
                size = without(rows, size, segment.notWhole);
            return withoutReplaced(rows, size);
        }

        private int withoutReplaced(int[] rows, int size)
        {
            // a search can pass millions of replaced rows; to combine the sets costs as much as a test of some of the rows
            if (replacedBySSTables.size() > 1 && (tested += size) > rowCount() / ROWS_FOR_ONE_COMBINED)
                replaceSets(segment.combine(replacedBySSTables));
            for (int i = 0; i < replacedBySSTables.size(); i++)
            {
                SparseFixedBitSet replaced = replacedBySSTables.get(i);
                int kept = 0;
                for (int j = 0; j < size; j++)
                {
                    int row = rows[j];
                    rows[kept] = row;
                    kept += replaced.get(row) ? 0 : 1;
                }
                size = kept;
            }
            for (int i = 0; i < replacedByMemtables.size(); i++)
            {
                DeadRows replaced = replacedByMemtables.get(i);
                int kept = 0;
                for (int j = 0; j < size; j++)
                {
                    if (!replaced.contains(rows[j], time))
                        rows[kept++] = rows[j];
                }
                size = kept;
            }
            return size;
        }

        @Override
        public void close()
        {
            keys.close();
            segment.checkDamage();
        }
    }

    /**
     * The documents of one shard of a memtable.
     */
    final class Shard implements Source
    {
        final Memtable memtable;
        final MemtableDocuments.Shard documents;
        int end;
        private final List<DeadRows> replaced = new ArrayList<>();
        int[] notWhole = new int[0];
        /** With the shards of memtables that still got writes. Another search can have more of their rows. */
        private final Map<MemtableDocuments.Shard, VersionPairs.InMemory> ownComparisons = new IdentityHashMap<>();

        @Override
        public long hash(int row)
        {
            return documents.hash(row);
        }

        private Shard(Memtable memtable, MemtableDocuments.Shard documents)
        {
            this.memtable = memtable;
            this.documents = documents;
        }

        /**
         * @return the rows of the documents that aren't indexed whole, which no search finds, without those that are replaced
         */
        int[] notWhole()
        {
            if (notWhole.length == 0)
                return notWhole;
            int[] rows = new int[notWhole.length];
            int size = 0;
            for (int row : notWhole)
            {
                if (!isReplaced(row))
                    rows[size++] = row;
            }
            return Arrays.copyOf(rows, size);
        }

        boolean overlaps(Shard other)
        {
            AbstractBounds<PartitionPosition> a = documents.bounds;
            AbstractBounds<PartitionPosition> b = other.documents.bounds;
            return (a.right.isMinimum() || b.left.compareTo(a.right) < 0) && (b.right.isMinimum() || a.left.compareTo(b.right) < 0);
        }

        @Override
        public RowKey rowKey(int row)
        {
            return documents.rowKey(row);
        }

        @Override
        public int find(RowKey key)
        {
            int row = documents.bounds.contains(key.partitionKey) ? documents.lastRow(key) : -1;
            // written after the search has begun
            while (row >= end)
                row = documents.previousVersion(row);
            return row;
        }

        @Override
        public long timestamp(int row)
        {
            return documents.timestamp(row);
        }

        @Override
        public long oldestTimestamp(int row)
        {
            return documents.oldestTimestamp(row);
        }

        /**
         * During a switch the old memtable can still have writes in flight.
         *
         * @return whether no more rows come to the shard after those of this view
         */
        boolean isFinal()
        {
            return !group.cfs.getTracker().getView().liveMemtables.contains(memtable) && end == documents.rowCount();
        }

        VersionPairs.InMemory comparison(Source other, Object key)
        {
            if (other != this && other instanceof Shard && !((Shard) other).isFinal())
                return ownComparisons.computeIfAbsent(((Shard) other).documents, k -> new VersionPairs.InMemory(null));
            VersionPairs.InMemory pair = documents.comparisons.get(key);
            // A segment that was built again has the same key, so ask after the pair is there.
            if (pair != null && !(other instanceof Segment && ((Segment) other).segment.isRemoved))
                return pair;
            synchronized (group.segments)
            {
                // A view can still be using a discarded source. Nobody would forget it later.
                if (group.existingDocuments(memtable) == null ||
                    (other instanceof Shard ? group.existingDocuments(((Shard) other).memtable) == null : ((Segment) other).segment.isRemoved || !group.segments.has(key)))
                    return new VersionPairs.InMemory(null);
                return documents.comparisons.computeIfAbsent(key, k -> new VersionPairs.InMemory(memtable));
            }
        }

        /**
         * To be called after {@link MemtableDocuments.Shard#waitForMarks}. A search can find two documents of a row that is written while the view is taken.
         *
         * @return whether no later document of the row is in the view
         */
        boolean isLast(int row)
        {
            return !documents.isMarked(row, memtable) || find(documents.rowKey(row)) == row;
        }

        private boolean isLeftOut(int row)
        {
            return notWhole.length > 0 && Arrays.binarySearch(notWhole, row) >= 0 || isReplaced(row);
        }

        private void takeReplaced()
        {
            if (documents.replaced.isEmpty())
                return;
            for (Memtable other : fragment.memtables)
                take(documents.replaced, other);
            for (Segment other : segments)
                take(documents.replaced, other.segment.descriptor);
        }

        private void take(Map<Object, DeadRows> all, Object newer)
        {
            DeadRows rows = all.get(newer);
            if (rows != null)
                replaced.add(rows);
        }

        /**
         * @return whether the memtable or a newer one has a newer document in its place, or the row has none as it couldn't be added
         */
        private boolean isReplaced(int row)
        {
            if (documents.isFailed(row) || documents.isDeletion(row))
                return true;
            for (int i = 0; i < replaced.size(); i++)
            {
                if (replaced.get(i).contains(row, time))
                    return true;
            }
            return false;
        }

        @Override
        public void rejected(int row, RowKey key, long timestamp) throws IOException
        {
            if (documentSource.areMerged())
                return;
            Object newer = newerInMemtables(key, timestamp);
            for (int i = 0; i < segments.size() && newer == null; i++)
            {
                // a compaction can drop the deletion that replaces this row, if the row came later
                if (group.isCompacted(segments.get(i).segment.descriptor))
                    continue;
                if (segments.get(i).keys.hides(key.partitionKey.getToken().getLongValue(), key.partitionKey.getKey(), key.clusteringBytes(), timestamp))
                    newer = segments.get(i).segment.descriptor;
            }
            if (newer != null)
                group.mark(documents.replaced, newer, row);
        }
    }
}
