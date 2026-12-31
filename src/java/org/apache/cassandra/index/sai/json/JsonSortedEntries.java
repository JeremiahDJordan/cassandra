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
import java.util.BitSet;
import java.util.Collections;
import java.util.IdentityHashMap;
import java.util.List;
import java.util.Set;

import javax.annotation.Nullable;

import com.google.common.annotations.VisibleForTesting;

import org.apache.cassandra.cql3.ColumnIdentifier;
import org.apache.cassandra.db.ColumnFamilyStore;
import org.apache.cassandra.db.PartitionPosition;
import org.apache.cassandra.db.partitions.ImmutableBTreePartition;
import org.apache.cassandra.db.rows.Row;
import org.apache.cassandra.dht.AbstractBounds;
import org.apache.cassandra.index.json.JsonExpression;
import org.apache.cassandra.index.json.RowDocument;
import org.apache.cassandra.index.json.RowKey;
import org.apache.cassandra.index.json.SortedPlace;
import org.apache.cassandra.index.json.model.Encodings;
import org.apache.cassandra.index.json.model.EscapedPaths;
import org.apache.cassandra.index.json.query.SortOrder;
import org.apache.cassandra.index.json.text.SearchLimit;
import org.apache.cassandra.index.sai.disk.json.MemorySearch;
import org.apache.cassandra.index.sai.disk.json.SegmentCondition;
import org.apache.cassandra.index.sai.disk.json.SegmentKeys;
import org.apache.cassandra.index.sai.disk.json.SortedFields;
import org.apache.cassandra.index.sai.disk.json.SortedSearch;
import org.apache.cassandra.tracing.Tracing;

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

    private final JsonIndexGroup group;
    private final String path;
    @Nullable
    private final SortOrder fields;
    private final boolean isDescending;

    private final List<SortedSearch.Input> inputs = new ArrayList<>();
    private final List<JsonIndexView.Segment> segments = new ArrayList<>();
    @Nullable
    private DividedRows.SkippedParts skipped;
    private boolean areListsWanted;
    private long entriesWithoutValue;

    @Nullable
    private SortedSearch.Start start;
    private int batch;

    JsonSortedEntries(ColumnFamilyStore cfs, JsonIndexGroup group, JsonExpression expression,
                      List<AbstractBounds<PartitionPosition>> ranges, @Nullable SortedPlace after, int limit, SearchLimit work)
    {
        super(cfs, group, expression, ranges, expression.order(), after, limit,
              ConditionChoice.Read.IN_ORDER, work);
        this.group = group;
        SortOrder sort = expression.query().sort();
        this.path = sort.path();
        this.fields = sort.isCompound() ? sort : null;
        this.isDescending = sort.fields().get(0).isDescending;
        this.start = after == null ? null : start(after);
        this.batch = Math.min(maxBatch, Math.max(firstBatch, conditions.reads(Math.min(limit, firstBatch))));
        try
        {
            view.askForEdges(work);
            findInputs();
            if (beginsWithMissing())
                skipParts();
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
     * @return whether the search begins among the documents that lack the first value. Another one can end before it comes to them, so it doesn't load the lists for that
     */
    private boolean beginsWithMissing()
    {
        if (start != null)
            return typedValue(fields == null ? after.sortKey : firstValue(after)) == null;
        SortOrder.Field first = expression.query().sort().fields().get(0);
        return first.missing == null ? !isDescending : first.missing == SortOrder.Missing.FIRST;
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
            int[] runs = skipped == null ? segment.rowsIn(cfs, work) : skipped.searched[i];
            if (runs.length == 0)
                continue;
            segments.add(segment);
            inputs.add(new SortedSearch.Input(segment.reader, segment, segment.token(0), runs));
        }
    }

    /**
     * Leaves out the parts that needn't be searched, if there are lists of them.
     */
    private void skipParts() throws IOException
    {
        if (filter.divided() == null)
            return;
        List<String> columns = columnsOfPlace();
        List<String> paths = columns != null ? columns : pathsOfPlace();
        if (paths.isEmpty())
            return;
        if (entriesWithoutValue > DividedRows.minLookUps && !areListsWanted)
        {
            areListsWanted = true;
            filter.divided().wantSkippedParts(paths, columns != null);
        }
        skipped = filter.divided().skippedParts(paths, columns != null);
        if (skipped != null)
            findInputs();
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
    @Nullable
    List<String> columnsOfPlace()
    {
        List<String> columns = new ArrayList<>();
        boolean isDivisible = false;
        int values = 0;
        for (SortOrder.Field field : expression.query().sort().fields())
        {
            List<String> segments = EscapedPaths.split(field.path);
            String column = EscapedPaths.join(segments.subList(0, 1));
            // each part has the key
            if (cfs.metadata().getColumn(ColumnIdentifier.getInterned(segments.get(0), true)).isPrimaryKeyColumn())
                continue;
            values++;
            if (!columns.contains(column))
                columns.add(column);
            isDivisible |= documents.isDivisible(segments);
        }
        return isDivisible || values > 1 ? columns : null;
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
        start = start(after);
        batch = firstBatch;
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

    private void addNotWhole(Hit hit, SortKeys known, List<Found> all)
    {
        if (!JsonIndexView.isIn(ranges, hit.key.partitionKey))
            return;
        byte[] sortKey = fields == null ? known.get(path, hit.row) : known.get(fields, hit.row, expression.keyColumns(), hit.key);
        if (sortKey == SortKeys.NOT_VALID)
            return;
        if (sortKey == null)
        {
            work.readRows(1);
            ImmutableBTreePartition partition = read(hit.key);
            Row row = row(partition, hit.key);
            RowDocument document = row == null ? null : documents.documentOf(hit.key.partitionKey, row);
            boolean hasDocument = document != null && !document.isDeletion();
            sortKey = hasDocument ? expression.sortKey(hit.key, document) : null;
            if (documents.areMerged())
            {
                // another part can change the place of the row without a change of this one
                Found ofRow = sortKey == null ? null : hit.found(expression.compact(sortKey));
                if (ofRow != null && (after == null || order.compare(ofRow.place, after) > 0))
                    all.add(ofRow);
                return;
            }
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
        if (skipped == null && entriesWithoutValue > 0)
            skipParts();
        List<Hit> hits = hits(batch);
        boolean isLast = hits.size() < batch;
        if (fields != null)
        {
            Set<Hit> withoutPlace = withoutPlace(hits, isLast);
            for (Hit hit : hits)
                if (JsonIndexView.isIn(ranges, hit.key.partitionKey) && !withoutPlace.contains(hit))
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

        Set<Hit> withoutPlace = withoutPlace(hits.subList(0, size), isLast);
        for (Hit hit : hits.subList(0, size))
        {
            if (JsonIndexView.isIn(ranges, hit.key.partitionKey) && !withoutPlace.contains(hit))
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
     * @param isLast whether no more hits come after these
     * @return the hits without a value in rows that have one from another part, so that a read would only show that they aren't there
     */
    private Set<Hit> withoutPlace(List<Hit> hits, boolean isLast) throws IOException
    {
        if (filter.divided() == null)
            return Collections.emptySet();
        List<Hit> missing = new ArrayList<>();
        // the next search begins behind the last row, and another part of it at the same place doesn't come then
        RowKey lastKey = isLast || hits.isEmpty() ? null : hits.get(hits.size() - 1).key;
        for (Hit hit : hits)
        {
            if (isMissing(hit) && !hit.key.equals(lastKey))
                missing.add(hit);
        }
        if (missing.isEmpty())
            return Collections.emptySet();
        entriesWithoutValue += missing.size();
        List<RowKey> keys = new ArrayList<>(missing.size());
        List<JsonIndexView.Source> sources = new ArrayList<>(missing.size());
        for (Hit hit : missing)
        {
            keys.add(hit.key);
            sources.add(hit.source);
        }
        List<String> columns = columnsOfPlace();
        BitSet left = filter.divided().havePlaceElsewhere(keys, sources, columns != null ? columns : pathsOfPlace(), columns != null);
        Set<Hit> withoutPlace = Collections.newSetFromMap(new IdentityHashMap<>());
        for (int i = left.nextSetBit(0); i >= 0; i = left.nextSetBit(i + 1))
            withoutPlace.add(missing.get(i));
        return withoutPlace;
    }

    /**
     * @return the paths of the sort without columns of the key
     */
    private List<String> pathsOfPlace()
    {
        List<String> paths = new ArrayList<>();
        for (SortOrder.Field field : expression.query().sort().fields())
        {
            if (!cfs.metadata().getColumn(ColumnIdentifier.getInterned(EscapedPaths.split(field.path).get(0), true)).isPrimaryKeyColumn())
                paths.add(field.path);
        }
        return paths;
    }

    /**
     * @return whether the part of the row lacks one of the values that give its place
     */
    private boolean isMissing(Hit hit)
    {
        if (fields == null || hit.value == null)
            return hit.value == null;
        byte[][] values = fields.split(hit.value);
        for (int i = 0; i < values.length; i++)
        {
            if (fields.fields().get(i).keyColumn == null && typedValue(values[i]) == null)
                return true;
        }
        return false;
    }

    /**
     * Finds all rows with the same start of a long string.
     */
    private void searchStrings(List<Hit> hits, boolean isLast) throws IOException
    {
        byte[] value = hits.get(0).value;
        int limit = batch;
        while (!isLast && Arrays.equals(hits.get(hits.size() - 1).value, value))
        {
            limit = Math.multiplyExact(limit, 2);
            hits = hits(limit);
            isLast = hits.size() < limit;
        }

        List<Found> ofValue = new ArrayList<>();
        boolean isAtEnd = true;
        for (Hit hit : hits)
        {
            isAtEnd = Arrays.equals(hit.value, value);
            if (!isAtEnd)
                break;
            if (!JsonIndexView.isIn(ranges, hit.key.partitionKey))
                continue;
            work.readRows(1);
            ImmutableBTreePartition partition = read(hit.key);
            Row row = row(partition, hit.key);
            // an expiring document counts, as it does for all entries
            SortedPlace place = row == null ? null : expression.place(hit.key, row, 0, work);
            if (place == null || !Arrays.equals(typedValue(place.sortKey), value))
                rejected(hit.found(value), partition.partitionLevelDeletion(), row);
            else if (after == null || order.compare(place, after) > 0)
                ofValue.add(hit.found(place.sortKey));
            // the next search begins with the same string
            if (areTooManyInVain() && lookUpAll())
                return;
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

    private void askForKeys(List<SortedSearch.Hit> hits) throws IOException
    {
        List<JsonIndexView.Segment> searched = new ArrayList<>();
        List<int[]> rows = new ArrayList<>();
        for (int i = 0; i < segments.size(); i++)
        {
            int[] ofSegment = new int[hits.size()];
            int size = 0;
            for (SortedSearch.Hit hit : hits)
            {
                if (hit.input == i)
                    ofSegment[size++] = hit.row;
            }
            if (size == 0)
                continue;
            searched.add(segments.get(i));
            rows.add(Arrays.copyOf(ofSegment, size));
        }
        view.askForKeys(searched, rows);
    }

    private SortedFields sortedFields(SortedFields.Keys keys)
    {
        return new SortedFields(fields, (input, row) -> readSortKey(keys.get(input, row)), work, expression.keyColumns(), keys);
    }

    @Nullable
    private byte[] readSortKey(RowKey key)
    {
        work.readRows(1);
        Row row = row(read(key), key);
        RowDocument document = row == null ? null : documents.documentOf(key.partitionKey, row);
        return document != null && !document.isDeletion() ? expression.sortKey(key, document) : null;
    }

    /**
     * @return the next ones in order, fewer than the limit only at the end
     */
    private List<Hit> hits(int limit) throws IOException
    {
        List<Hit> onDisk = new ArrayList<>();
        SortedSearch search = new SortedSearch(inputs, path, isDescending, conditions.lookedUp(), start, limit, work);
        SortedFields onSegments = fields == null ? null : sortedFields((input, row) -> segments.get(input).rowKey(row));
        List<SortedSearch.Hit> hitsOnDisk = search.search(onSegments);
        if (onSegments != null)
            onSegments.finish();
        Tracing.trace("Found {} of {} entries of the path {} in {} segments, tested {} rows in order and collected {}",
                      hitsOnDisk.size(), limit, path, inputs.size(), search.tested(), search.collected());
        if (!search.unknownRows().isEmpty())
            group.findInBackground(segments, search.unknownRows());
        askForKeys(hitsOnDisk);
        for (SortedSearch.Hit hit : hitsOnDisk)
        {
            JsonIndexView.Segment segment = segments.get(hit.input);
            onDisk.add(new Hit(fields == null ? hit.value : hit.sortKey, segment.rowKey(hit.row), segment, hit.row, segment.timestamp(hit.row)));
            // nearly each of them can be in another page, and the pages of a batch can take long
            segment.spendOnKeyPages(work);
        }
        List<Hit> inMemory = new ArrayList<>();
        SortedFields onShards = fields == null ? null : sortedFields((input, row) -> view.shards().get(input).documents.rowKey(row));
        MemorySearch memtables = onShards == null ? view.memory() : view.memory().withFields(onShards);
        List<SegmentCondition> ofShards = conditions.lookedUp();
        if (skipped != null && skipped.inMemory != null)
        {
            ofShards = new ArrayList<>(ofShards);
            ofShards.add(skipped.inMemory);
        }
        for (SortedSearch.Hit hit : memtables.page(path, isDescending, ofShards, start, limit, work))
        {
            JsonIndexView.Shard shard = view.shards().get(hit.input);
            inMemory.add(new Hit(fields == null ? hit.value : hit.sortKey, shard.documents.rowKey(hit.row), shard, hit.row, shard.documents.timestamp(hit.row)));
        }

        if (onShards != null)
            onShards.finish();

        List<Hit> hits = new ArrayList<>(Math.min(limit, onDisk.size() + inMemory.size()));
        int disk = 0;
        int memory = 0;
        while (hits.size() < limit && (disk < onDisk.size() || memory < inMemory.size()))
        {
            boolean isOnDisk = memory == inMemory.size() || disk < onDisk.size() && compare(onDisk.get(disk), inMemory.get(memory)) <= 0;
            hits.add(isOnDisk ? onDisk.get(disk++) : inMemory.get(memory++));
        }
        return hits;
    }

    private int compare(Hit left, Hit right)
    {
        int byValue;
        if (left.value == null || right.value == null)
            byValue = Boolean.compare(left.value != null, right.value != null);
        else
            byValue = Arrays.compareUnsigned(left.value, right.value);
        if (byValue != 0)
            return fields == null && isDescending ? -byValue : byValue;
        return left.key.compareTo(right.key);
    }
}
