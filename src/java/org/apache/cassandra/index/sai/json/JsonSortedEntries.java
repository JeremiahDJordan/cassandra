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
import java.util.Arrays;
import java.util.HashSet;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Set;

import javax.annotation.Nullable;

import com.google.common.annotations.VisibleForTesting;

import org.apache.cassandra.db.ColumnFamilyStore;
import org.apache.cassandra.db.DeletionTime;
import org.apache.cassandra.db.PartitionPosition;
import org.apache.cassandra.db.partitions.ImmutableBTreePartition;
import org.apache.cassandra.db.rows.Row;
import org.apache.cassandra.db.rows.RowPurger;
import org.apache.cassandra.dht.AbstractBounds;
import org.apache.cassandra.index.json.JsonExpression;
import org.apache.cassandra.index.json.RowDocument;
import org.apache.cassandra.index.json.model.Encodings;
import org.apache.cassandra.index.json.query.SortOrder;
import org.apache.cassandra.index.json.text.SearchLimit;
import org.apache.cassandra.index.sai.disk.json.MemorySearch;
import org.apache.cassandra.index.sai.disk.json.SegmentCondition;
import org.apache.cassandra.index.sai.disk.json.SegmentKeys;
import org.apache.cassandra.index.sai.disk.json.SortedFields;
import org.apache.cassandra.index.sai.disk.json.SortedSearch;
import org.apache.cassandra.service.reads.sorted.RowKey;
import org.apache.cassandra.service.reads.sorted.SortedPlace;
import org.apache.cassandra.tracing.Tracing;
import org.apache.cassandra.utils.ByteBufferUtil;

/**
 * The hits of a sorted query in one view of the index, found in batches that grow.
 * <p>
 * The keys of a segment have only the start of a long string. The rows of all strings with the same start are read to put them in order.
 */
final class JsonSortedEntries extends BatchedEntries
{
    @VisibleForTesting
    static volatile int firstBatch = 32;
    @VisibleForTesting
    static volatile int maxBatch = 1024;
    /** The sort key of a document that lacks the path. */
    private static final byte[] MISSING = Encodings.sortKey(null, SegmentKeys.MAX_STRING_BYTES);

    private final JsonIndexGroup indexGroup;
    private final String path;
    @Nullable
    private final SortOrder fields;
    private final boolean isDescending;

    private final List<SortedSearch.Input> inputs = new ArrayList<>();
    private final List<JsonIndexView.Segment> segments = new ArrayList<>();
    /** Leaves out the entries of parts that have expired as a whole, {@code null} if there are none. One that deletes a value of the order still has the place of its row. */
    @Nullable
    private final SegmentCondition notGone;
    /** How many rows were read in vain because they are gone. After a batch of them the search leaves the others out, as to look for all of them can take longer than a page. */
    private int goneRows;

    @Nullable
    private SortedSearch.Start start;
    /** For {@link #byFirst} where it begins if it has come to no entry yet, {@code null} for the first of all. */
    @Nullable
    private final SortedSearch.Start firstStart;
    private int batch;

    /** The divided rows by their first value alone, if several parts of them can have something of the other columns. */
    @Nullable
    private JsonSortedEntries byFirst;
    /** Whether this finds only rows that are read for their place, for {@link #byFirst}. */
    private final boolean isByFirst;
    /** For {@link #byFirst} the entries that it is of. */
    @Nullable
    private final JsonSortedEntries ofAll;
    /** For {@link #byFirst} the first value that it has come to, and the one behind which it needn't look now. */
    @Nullable
    private byte[] lastFirstValue;
    @Nullable
    private byte[] searchedUpTo;
    /** The rows with the first value that the search has come to that were read for their place. */
    private final Set<RowKey> group = new HashSet<>();

    JsonSortedEntries(ColumnFamilyStore cfs, JsonIndexGroup group, JsonExpression expression,
                      List<AbstractBounds<PartitionPosition>> ranges, @Nullable SortedPlace after, int limit, long nowInSec, SearchLimit work)
    {
        super(cfs, group, expression, ranges, expression.order(), after, limit,
              ConditionChoice.Read.IN_ORDER, nowInSec, work);
        this.indexGroup = group;
        SortOrder sort = expression.query().sort();
        this.path = sort.path();
        this.fields = sort.isCompound() ? sort : null;
        this.isDescending = sort.fields().get(0).isDescending;
        this.start = after == null ? null : start(after);
        this.firstStart = null;
        this.notGone = documents.areMerged() && view.canHaveExpired(nowInSec) ? SegmentCondition.union(List.of(SegmentCondition.not(SegmentCondition.isGone(nowInSec, true, work)),
                                                                                                                SegmentCondition.hasDeletion(group.index.columnsOfPlace(sort, view)))) : null;
        int wanted = Math.min(limit, firstBatch);
        long reads = conditions.reads(wanted);
        // another search takes longer than to find a few rows more, and every other estimate is too low
        this.batch = (int) Math.min(maxBatch, Math.max(firstBatch, reads + (reads - wanted) / 2));
        this.isByFirst = false;
        this.ofAll = null;
        try
        {
            view.askForEdges(work);
            findInputs();
            if (!isOver && filter.divided() != null && filter.divided().canHaveRowsReadByFirst())
                byFirst = new JsonSortedEntries(this);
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
     * The divided rows in the order of the first value alone, from that of the start on.
     */
    private JsonSortedEntries(JsonSortedEntries others) throws IOException
    {
        super(others, others.expression.withFirstOfSort());
        this.indexGroup = others.indexGroup;
        SortOrder sort = expression.query().sort();
        this.path = sort.path();
        this.fields = sort.isCompound() ? sort : null;
        this.isDescending = others.isDescending;
        this.notGone = others.notGone;
        this.isByFirst = true;
        this.ofAll = others;
        byte[] first = others.after == null ? null : others.firstValue(others.after);
        if (first == null)
            this.start = null;
        else if (fields == null)
            this.start = SortedSearch.Start.at(typedValue(first));
        else
            // no row has a lesser token
            this.start = SortedSearch.Start.afterFields(typedValue(first), new byte[][]{ first }, Long.MIN_VALUE, ByteBufferUtil.EMPTY_BYTE_BUFFER, ByteBufferUtil.EMPTY_BYTE_BUFFER);
        this.firstStart = start;
        this.batch = firstBatch;
        findInputs();
    }

    @Override
    boolean isPlacedByRead(Found entry)
    {
        return super.isPlacedByRead(entry) || byFirst != null && group.contains(entry.place.key);
    }

    /**
     * All rows with the same first value are read before the first entry with it is given.
     */
    @Override
    boolean readGroup(@Nullable Found next) throws IOException
    {
        if (byFirst == null)
            return false;
        byFirst.findNextUpTo(next == null ? null : firstValue(next.place));
        Found first = byFirst.found.peek();
        if (first == null)
            return false;
        byte[] value = byFirst.valueOf(first);
        if (next != null && compareFirst(value, firstValue(next.place)) > 0)
            return false;

        group.clear();
        work.release(this, group);
        Map<RowKey, Found> reached = new LinkedHashMap<>();
        long bytes = 0;
        for (; first != null && Arrays.equals(byFirst.valueOf(first), value); first = byFirst.found.peek())
        {
            byFirst.pass();
            if (reached.putIfAbsent(first.place.key, first) == null)
            {
                bytes += BYTES_OF_A_READ_ENTRY + JsonCount.BYTES_OF_A_KEY + first.place.key.partitionKey.getKey().remaining();
                // before the first of them is read
                work.hold(this, group, bytes);
            }
            byFirst.findNextUpTo(value);
        }
        for (Found entry : reached.values())
        {
            group.add(entry.place.key);
            Found placed = readForPlace(entry.source, entry.row);
            // one with another value is read again when that is reached
            if (placed != null && Arrays.equals(firstValue(placed.place), value))
                notWhole.add(placed);
            else
                addWrittenSince(entry.source, entry.row);
        }
        return true;
    }

    /**
     * Searches until there is an entry, or no more with this first value or one before it.
     *
     * @param last {@code null} for all
     */
    private void findNextUpTo(@Nullable byte[] last) throws IOException
    {
        searchedUpTo = last;
        findNext();
    }

    @Override
    boolean isPastLast()
    {
        return searchedUpTo != null && lastFirstValue != null && compareFirst(lastFirstValue, searchedUpTo) > 0;
    }

    /**
     * Notes the first value that the search has come to.
     */
    private void reach(List<Hit> hits)
    {
        for (Hit hit : hits)
        {
            // the order of longer strings isn't known from their first part
            if (fields == null && hit.isCut())
                return;
        }
        byte[] last = hits.isEmpty() ? null : hits.get(hits.size() - 1).value;
        if (!hits.isEmpty())
            lastFirstValue = last == null ? MISSING : fields == null ? last : fields.split(last)[0];
    }

    private byte[] valueOf(Found entry)
    {
        return fields == null ? entry.place.sortKey : firstValue(entry.place);
    }

    private int compareFirst(byte[] left, byte[] right)
    {
        int order = Arrays.compareUnsigned(left, right);
        return isDescending ? -order : order;
    }

    private byte[] firstValue(SortedPlace place)
    {
        return (expression.keyColumns() == null ? fields.split(place.sortKey) : expression.keyColumns().values(place))[0];
    }

    private void findInputs() throws IOException
    {
        segments.clear();
        inputs.clear();
        for (int i = 0; i < view.segments().size(); i++)
        {
            JsonIndexView.Segment segment = view.segments().get(i);
            if (segment.rowCount() == 0)
                continue;
            int[] runs = segment.rowsIn(cfs, work);
            if (runs.length == 0)
                continue;
            segments.add(segment);
            inputs.add(new SortedSearch.Input(segment.reader, segment, segment.tokenBefore(0), runs));
        }
    }

    private SortedSearch.Start start(SortedPlace after)
    {
        if (fields != null)
        {
            byte[][] values = expression.keyColumns() == null ? fields.split(after.sortKey) : expression.keyColumns().values(after);
            RowKey key = after.key;
            return SortedSearch.Start.afterFields(typedValue(values[0]), values, key.partitionKey.getToken().getLongValue(),
                                                  key.partitionKey.getKey(), key.clusteringBytes());
        }
        byte[] value = typedValue(after.sortKey);
        // the rows with the same start of a string aren't in the order of their places
        return value != null && SegmentKeys.isCut(value)
               ? SortedSearch.Start.at(value)
               : after(value, after.key);
    }

    private static SortedSearch.Start after(@Nullable byte[] value, RowKey key)
    {
        return SortedSearch.Start.after(value, key.partitionKey.getToken().getLongValue(), key.partitionKey.getKey(), key.clusteringBytes());
    }

    /**
     * @return the value as the keys of a segment have it, {@code null} for a document that lacks the path
     */
    @Nullable
    private static byte[] typedValue(byte[] sortKey)
    {
        if (Arrays.equals(sortKey, MISSING) || sortKey[0] == Encodings.SORT_MISSING_LAST)
            return null;
        return SegmentKeys.cut(sortKey);
    }

    @Override
    boolean hasExactPlace(SortedPlace place)
    {
        if (fields == null)
            return !SegmentKeys.isCut(SegmentKeys.cut(place.sortKey));
        byte[][] values = fields.split(place.sortKey);
        for (int i = 0; i < values.length; i++)
            if (fields.fields().get(i).keyColumn == null && SegmentKeys.isCut(SegmentKeys.cut(values[i])))
                return false;
        return true;
    }

    @Override
    void startAgain()
    {
        start = after == null ? firstStart : start(after);
        batch = firstBatch;
        lastFirstValue = null;
    }

    /**
     * The searches leave these documents out, since a segment can't tell where they are in the order. Their places are read once for all queries with this sort.
     */
    @Override
    List<Found> readNotWhole() throws IOException
    {
        List<Found> all = new ArrayList<>();
        for (JsonIndexView.Segment segment : view.segments())
        {
            for (int row : segment.notWhole())
                addNotWhole(new Hit(null, segment.rowKey(row), segment, row, segment.timestamp(row)), segment.segment.sortKeys, all);
        }
        for (JsonIndexView.Shard shard : view.shards())
        {
            for (int row : shard.notWhole())
                addNotWhole(new Hit(null, shard.documents.rowKey(row), shard, row, shard.documents.timestamp(row)), shard.documents.sortKeys, all);
        }
        return all;
    }

    private void addNotWhole(Hit hit, SortKeys known, List<Found> all) throws IOException
    {
        if (!JsonIndexView.isIn(ranges, hit.key.partitionKey))
            return;
        if (documents.areMerged())
        {
            // another part can change the place of the row without a change of this one
            Found ofRow = readForPlace(hit.source, hit.row);
            if (ofRow != null)
                all.add(ofRow);
            return;
        }
        byte[] sortKey = fields == null ? known.get(path, hit.row) : known.get(fields, hit.row, expression.keyColumns(), hit.key);
        if (sortKey == SortKeys.NOT_VALID)
            return;
        if (sortKey == null)
        {
            ImmutableBTreePartition partition = read(hit.key);
            Row row = row(partition, hit.key);
            RowDocument document = row == null ? null : documents.documentOf(hit.key.partitionKey, row);
            boolean hasDocument = document != null && !document.isDeletion();
            sortKey = hasDocument ? expression.sortKey(hit.key, document) : null;
            // a newer document may have come after the view was taken, so nothing else finds the row at its place
            if (hasDocument && document.timestamp() == hit.timestamp)
            {
                if (fields == null || sortKey == null)
                    known.put(path, hit.row, sortKey == null ? SortKeys.NOT_VALID : sortKey);
                else
                {
                    byte[][] values = fields.split(sortKey);
                    for (int i = 0; i < values.length; i++)
                        if (fields.fields().get(i).keyColumn == null && fields.fields().get(i).missing == null)
                            known.put(fields.fields().get(i).path, hit.row, values[i]);
                }
            }
            else
                rejected(hit.found(MISSING), partition.partitionLevelDeletion(), row);
            if (sortKey == null)
                return;
        }
        Found entry = hit.found(expression.compact(sortKey));
        if (after == null || order.compare(entry.place, after) > 0)
            all.add(entry);
    }

    @Override
    void search() throws IOException
    {
        List<Hit> hits = hits(batch);
        boolean isLast = hits.size() < batch;
        if (isByFirst)
            reach(hits);
        if (fields != null)
        {
            for (Hit hit : hits)
                if (JsonIndexView.isIn(ranges, hit.key.partitionKey))
                    found.add(hit.found(expression.compact(hit.value)));
            if (isLast)
                isOver = true;
            else
            {
                Hit last = hits.get(hits.size() - 1);
                start = start(new SortedPlace(last.value, last.key));
            }
            batch = Math.min(2 * batch, maxBatch);
            return;
        }
        int size = 0;
        while (size < hits.size() && !hits.get(size).isCut())
            size++;
        if (size < hits.size() && size == 0)
        {
            // reads all rows with the same start, so only those that can match should be among them
            if (!conditions.lookUpAll())
                searchStrings(hits, isLast);
            return;
        }

        for (Hit hit : hits.subList(0, size))
        {
            if (JsonIndexView.isIn(ranges, hit.key.partitionKey))
                found.add(hit.found(hit.value == null ? MISSING : hit.value));
        }
        if (size < hits.size())
            start = SortedSearch.Start.at(hits.get(size).value);
        else if (isLast)
            isOver = true;
        else
            start = hits.get(size - 1).start();
        batch = Math.min(2 * batch, maxBatch);
    }

    /**
     * Finds all rows with the same start of a long string.
     */
    private void searchStrings(List<Hit> hits, boolean isLast) throws IOException
    {
        byte[] value = hits.get(0).value;
        int limit = batch;
        work.release(this, found);
        // a search for more rows can have others before these, which the one before has left out as they don't match
        while (!isLast && compareValues(hits.get(hits.size() - 1).value, value) <= 0)
        {
            limit = Math.multiplyExact(limit, 2);
            // before they are there, and then the entries of those that match
            work.hold(this, found, (long) limit * (BYTES_OF_A_READ_ENTRY + JsonCount.BYTES_OF_A_KEY));
            hits = hits(limit);
            isLast = hits.size() < limit;
        }

        List<Found> ofValue = new ArrayList<>();
        boolean isAtEnd = true;
        for (Hit hit : hits)
        {
            int byValue = compareValues(hit.value, value);
            isAtEnd = byValue <= 0;
            if (!isAtEnd)
                break;
            if (byValue < 0 || !JsonIndexView.isIn(ranges, hit.key.partitionKey))
                continue;
            ImmutableBTreePartition partition = read(hit.key);
            Row row = row(partition, hit.key);
            // a document that has expired since the query began counts, as it does for all entries
            SortedPlace place = row == null ? null : expression.place(hit.key, row, timeOfPlace(), work);
            if (place == null || !Arrays.equals(typedValue(place.sortKey), value))
            {
                rejected(hit.found(value), partition.partitionLevelDeletion(), row);
                if (place != null)
                    (isByFirst ? ofAll : this).addWrittenSince(hit.source, hit.row);
            }
            else if (after == null || order.compare(place, after) > 0)
                ofValue.add(hit.found(place.sortKey));
        }
        ofValue.sort((left, right) -> order.compare(left.place, right.place));
        found.addAll(ofValue);
        start = SortedSearch.Start.after(value, Long.MAX_VALUE, null, null);
        isOver = isLast && isAtEnd;
    }

    /**
     * A row of a segment that may match.
     */
    private static final class Hit
    {
        @Nullable
        private final byte[] value;
        private final RowKey key;
        private final JsonIndexView.Source source;
        private final int row;
        private final long timestamp;

        private Hit(@Nullable byte[] value, RowKey key, JsonIndexView.Source source, int row, long timestamp)
        {
            this.value = value;
            this.key = key;
            this.source = source;
            this.row = row;
            this.timestamp = timestamp;
        }

        private boolean isCut()
        {
            return value != null && SegmentKeys.isCut(value);
        }

        private SortedSearch.Start start()
        {
            return after(value, key);
        }

        private Found found(byte[] sortKey)
        {
            return new Found(new SortedPlace(sortKey, key), source, row, timestamp);
        }
    }

    private SortedFields sortedFields(SortedFields.Keys keys)
    {
        return new SortedFields(fields, (input, row) -> readSortKey(keys.get(input, row)), work, expression.keyColumns(), keys);
    }

    @Nullable
    private byte[] readSortKey(RowKey key)
    {
        Row row = row(read(key), key);
        RowDocument document = row == null ? null : documents.documentOf(key.partitionKey, row);
        return document != null && !document.isDeletion() ? expression.sortKey(key, document) : null;
    }

    @Override
    public void rejected(Entry entry, DeletionTime partitionDeletion, @Nullable Row row)
    {
        super.rejected(entry, partitionDeletion, row);
        if (notGone != null && goneRows < firstBatch && (row == null || !row.hasLiveData(timeOfPlace(), RowPurger.PURGE_EMPTY_ROWS)) && ++goneRows == firstBatch)
        {
            // the next pages have it, too
            notGone.use();
            conditions.changed();
        }
    }

    private List<SegmentCondition> conditions() throws IOException
    {
        boolean leavesOutGone = notGone != null && goneRows >= firstBatch;
        if (!isByFirst && !leavesOutGone)
            return conditions.lookedUp();
        List<SegmentCondition> all = new ArrayList<>(conditions.lookedUp());
        if (isByFirst)
            all.addAll(filter.divided().areReadByFirst());
        if (leavesOutGone)
            all.add(notGone);
        return all;
    }

    /**
     * @return the next ones in order, fewer than the limit only at the end
     */
    private List<Hit> hits(int limit) throws IOException
    {
        SortedSearch search = new SortedSearch(inputs, path, isDescending, conditions(), start, limit, work);
        SortedFields onSegments = fields == null ? null : sortedFields((input, row) -> segments.get(input).rowKey(row));
        List<SortedSearch.Hit> hitsOnDisk = search.search(onSegments);
        if (onSegments != null)
            onSegments.finish();
        Tracing.trace("Found {} of {} entries of the path {} in {} segments, tested {} rows in order and collected {}",
                      hitsOnDisk.size(), limit, path, inputs.size(), search.tested(), search.collected());
        if (!search.unknownRows().isEmpty())
            indexGroup.findInBackground(segments, search.unknownRows());
        Hit[] onDisk = new Hit[hitsOnDisk.size()];
        view.lookUp(onDisk.length, i -> {
            SortedSearch.Hit hit = hitsOnDisk.get(i);
            JsonIndexView.Segment segment = segments.get(hit.input);
            onDisk[i] = new Hit(fields == null ? hit.value : hit.sortKey, segment.rowKey(hit.row), segment, hit.row, segment.timestamp(hit.row));
            // nearly each of them can be in another page, and the pages of a batch can take long
            segment.spendOnKeyPages(work);
        }, work);
        List<Hit> inMemory = new ArrayList<>();
        SortedFields onShards = fields == null ? null : sortedFields((input, row) -> view.shards().get(input).documents.rowKey(row));
        MemorySearch memtables = onShards == null ? view.memory() : view.memory().withFields(onShards);
        for (SortedSearch.Hit hit : memtables.page(path, isDescending, conditions(), start, limit, work))
        {
            JsonIndexView.Shard shard = view.shards().get(hit.input);
            inMemory.add(new Hit(fields == null ? hit.value : hit.sortKey, shard.documents.rowKey(hit.row), shard, hit.row, shard.documents.timestamp(hit.row)));
        }

        if (onShards != null)
            onShards.finish();

        List<Hit> hits = new ArrayList<>(Math.min(limit, onDisk.length + inMemory.size()));
        int disk = 0;
        int memory = 0;
        while (hits.size() < limit && (disk < onDisk.length || memory < inMemory.size()))
        {
            boolean isOnDisk = memory == inMemory.size() || disk < onDisk.length && compare(onDisk[disk], inMemory.get(memory)) <= 0;
            hits.add(isOnDisk ? onDisk[disk++] : inMemory.get(memory++));
        }
        return hits;
    }

    private int compare(Hit left, Hit right)
    {
        int byValue = compareValues(left.value, right.value);
        return byValue != 0 ? byValue : left.key.compareTo(right.key);
    }

    private int compareValues(@Nullable byte[] left, @Nullable byte[] right)
    {
        int byValue;
        if (left == null || right == null)
            byValue = Boolean.compare(left != null, right != null);
        else
            byValue = Arrays.compareUnsigned(left, right);
        return fields == null && isDescending ? -byValue : byValue;
    }
}
