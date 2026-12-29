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
import java.util.ArrayList;
import java.util.Arrays;
import java.util.IdentityHashMap;
import java.util.Iterator;
import java.util.List;
import java.util.Map;
import java.util.function.IntUnaryOperator;
import java.util.function.Supplier;
import javax.annotation.Nullable;

import com.google.common.annotations.VisibleForTesting;

import org.agrona.collections.IntArrayList;
import org.apache.cassandra.db.ColumnFamilyStore;
import org.apache.cassandra.db.PartitionPosition;
import org.apache.cassandra.dht.AbstractBounds;
import org.apache.cassandra.index.json.FilteredKeys;
import org.apache.cassandra.index.json.JsonExpression;
import org.apache.cassandra.index.json.RowKey;
import org.apache.cassandra.index.json.search.UnorderedRows;
import org.apache.cassandra.index.json.text.RowIterator;
import org.apache.cassandra.index.json.text.SearchLimit;
import org.apache.cassandra.index.json.text.SearchSteps;
import org.apache.cassandra.index.sai.disk.json.KeyLookups;
import org.apache.cassandra.index.sai.disk.json.RowSearch;
import org.apache.cassandra.index.sai.disk.json.RowSet;
import org.apache.cassandra.index.sai.disk.json.RowTests;
import org.apache.cassandra.index.sai.disk.json.SegmentCondition;
import org.apache.cassandra.index.sai.disk.json.SegmentReader;
import org.apache.cassandra.io.util.FileUtils;
import org.apache.cassandra.io.util.Prefetches;
import org.apache.cassandra.utils.concurrent.OpOrder;

/**
 * The keys that match a filter in the segments of a node.
 */
final class JsonFilteredKeys implements FilteredKeys
{
    /** Of a shard in memory, to know how many of its rows are in the ranges. */
    private static final int MAX_ROWS_COMPARED = 1000;
    /** With more rows no search treats the filter as a narrow one. */
    @VisibleForTesting
    static volatile int maxRowsCounted = 10_000;

    private final ColumnFamilyStore cfs;
    private final List<AbstractBounds<PartitionPosition>> ranges;
    private final SearchLimit work;
    private final JsonExpression expression;
    private final List<SegmentCondition> conditions;
    private final JsonIndexSearcher searcher;

    /** The readers of the memory of the view. */
    private final OpOrder.Group reading;
    private final JsonIndexView view;
    /** For each segment of the view. */
    private final List<RowTests> tests = new ArrayList<>();
    private int[] rows = new int[0];
    /** Batches from the exact count on disk, only for this view and its ranges. */
    private Map<JsonIndexView.Segment, List<int[]>> countedRows = Map.of();

    @Nullable
    private JsonIndexSearcher.Hits hits;
    /**
     * The only keys in the ranges that the filter accepts, ascending, or {@code null} if it doesn't name them. A search for the nearest vectors compares only
     * these. There are none for {@link org.apache.cassandra.index.json.query.Filter.Kind#NOTHING}, whose conditions would let all documents through.
     */
    @Nullable
    private final List<RowKey> named;
    /** Those of them that can match, {@code null} until they are asked for. */
    @Nullable
    private Iterator<RowKey> matchingNamed;

    JsonFilteredKeys(ColumnFamilyStore cfs, JsonIndexGroup group, JsonExpression expression, List<AbstractBounds<PartitionPosition>> ranges, SearchLimit work,
                     Supplier<Prefetches> newPrefetches)
    {
        this.cfs = cfs;
        this.ranges = ranges;
        this.work = work;
        this.expression = expression;
        this.named = expression.namedKeys(cfs.getPartitioner(), ranges);
        this.conditions = FilterConditions.orAnyDocument(FilterConditions.of(expression.query().filter(), group.index.patternPaths(), work));
        this.searcher = new JsonIndexSearcher(cfs, group, null, expression);

        reading = cfs.readOrdering.start();
        try
        {
            view = group.view(ranges, work, newPrefetches);
            work.countSSTables(view.segments().size());
        }
        catch (Throwable t)
        {
            reading.close();
            throw t;
        }
    }

    private List<RowTests> tests() throws IOException
    {
        if (tests.isEmpty())
        {
            askForTests();
            for (JsonIndexView.Segment segment : view.segments())
            {
                RowTests ofSegment = new RowTests(segment.reader, segment, conditions, segment.rowsIn(cfs, work), work);
                tests.add(ofSegment);
            }
        }
        return tests;
    }

    private void askForTests() throws IOException
    {
        List<SegmentReader> segments = new ArrayList<>();
        for (JsonIndexView.Segment segment : view.segments())
            segments.add(segment.reader);
        KeyLookups.askForConditions(segments, conditions, work);
        view.askForEdges(work);
    }

    @Override
    public long expected() throws IOException
    {
        // the segments don't know the keys
        if (named != null)
            return named.size();
        int max = maxRowsCounted;
        double expected = expectedInMemory(false);
        for (int i = 0; i < tests().size(); i++)
            expected += tests().get(i).count();
        if (expected <= max)
            return (long) Math.ceil(expected);

        // these numbers are those of one condition, some of them are estimates, and a row can be in several lists, so they don't prove that there are so many
        Map<JsonIndexView.Segment, List<int[]>> batches = new IdentityHashMap<>();
        long counted = (long) Math.ceil(expectedInMemory(true));
        for (int i = 0; i < view.segments().size() && counted <= max; i++)
        {
            JsonIndexView.Segment segment = view.segments().get(i);
            List<int[]> ofSegment = new ArrayList<>();
            counted += countRows(segment, max - counted, ofSegment);
            batches.put(segment, ofSegment);
        }
        if (counted <= max)
            countedRows = batches;
        return counted <= max ? counted : Math.max(counted, (long) expected);
    }

    private double expectedInMemory(boolean isExact) throws IOException
    {
        double expected = 0;
        for (int i = 0; i < view.shards().size(); i++)
        {
            RowSet matching = view.searchedShard(i).rows(conditions, isExact, work);
            IntArrayList compared = new IntArrayList();
            int step = 1 + matching.size() / MAX_ROWS_COMPARED;
            RowIterator rows = matching.iterator();
            int position = 0;
            for (int row = rows.next(); row != RowIterator.END; row = rows.next())
            {
                if (position++ % step == 0)
                    compared.addInt(row);
            }
            expected += matching.size() * partInRanges(view.shards().get(i), compared.size(), compared::getInt);
        }
        return expected;
    }

    /**
     * @return the number of rows that match all conditions, or if there are more than the given number, one that is greater
     */
    private long countRows(JsonIndexView.Segment segment, long max, List<int[]> batches) throws IOException
    {
        long counted = 0;
        int[] runs = segment.rowsIn(cfs, work);
        if (runs.length == 0)
            return 0;
        int[] found = new int[JsonIndexSearcher.MAX_ROWS_OF_FILTER];
        try (RowSearch search = RowSearch.open(segment.reader, segment, conditions, runs, true, work))
        {
            // the rest of the segment can be long, and have no more of them
            for (int size = 1; size > 0 && counted <= max; counted += size)
            {
                size = search.next(found);
                if (size > 0 && counted + size <= max)
                    batches.add(Arrays.copyOf(found, size));
            }
        }
        return counted;
    }

    @Override
    public long documents() throws IOException
    {
        double documents = 0;
        for (JsonIndexView.Shard shard : view.shards())
            documents += shard.documents.rowCount() * partInRanges(shard, shard.documents.rowCount(), row -> row);
        for (int i = 0; i < tests().size(); i++)
            documents += tests().get(i).documents() * partInRanges(view.segments().get(i));
        return (long) Math.ceil(documents);
    }

    /**
     * @param row by its position, below the count
     */
    private double partInRanges(JsonIndexView.Shard shard, int count, IntUnaryOperator row)
    {
        int step = 1 + count / MAX_ROWS_COMPARED;
        int compared = 0;
        int inRanges = 0;
        for (int position = 0; position < count; position += step)
        {
            compared++;
            if (JsonIndexView.isIn(ranges, shard.documents.key(row.applyAsInt(position))))
                inRanges++;
        }
        return count == 0 ? 0 : (double) inRanges / compared;
    }

    private double partInRanges(JsonIndexView.Segment segment) throws IOException
    {
        long rows = 0;
        int[] runs = segment.rowsIn(cfs, work);
        for (int i = 0; i < runs.length; i += 2)
            rows += runs[i + 1] - runs[i];
        return segment.rowCount() == 0 ? 0 : (double) rows / segment.rowCount();
    }

    @Override
    @Nullable
    public RowKey next() throws IOException
    {
        if (named != null)
        {
            if (matchingNamed == null)
                matchingNamed = retain(named).iterator();
            return matchingNamed.hasNext() ? matchingNamed.next() : null;
        }
        if (hits == null)
            hits = searcher.new Hits(view, conditions, null, true, work, countedRows);
        RowKey key;
        do
        {
            work.spend(1);
            UnorderedRows.Entry entry = hits.next(null);
            key = entry == null ? null : entry.key;
        }
        while (key != null && !expression.mayMatch(key.partitionKey));
        return key;
    }

    @Override
    public List<RowKey> retain(List<RowKey> keys) throws IOException
    {
        work.spend(SearchSteps.ROW_TESTED * keys.size());
        boolean[] isRetained = new boolean[keys.size()];
        for (int i = 0; i < isRetained.length; i++)
            isRetained[i] = view.isInMemory(keys.get(i));

        if (view.isAsking())
            view.askForRowsOf(keys, isRetained, work);

        if (rows.length < isRetained.length)
            rows = new int[isRetained.length];
        int[] positions = new int[isRetained.length];
        for (int i = 0; i < view.segments().size(); i++)
        {
            JsonIndexView.Segment segment = view.segments().get(i);
            int size = 0;
            int steps = 0;
            for (int j = 0; j < isRetained.length; j++)
            {
                if (isRetained[j])
                    continue;
                int row = segment.find(keys.get(j));
                steps += row < 0 ? SearchSteps.ROW_TESTED : SearchSteps.LOOKUP;
                if (row < 0)
                    continue;
                if (Arrays.binarySearch(segment.segment.notWhole, row) >= 0)
                {
                    isRetained[j] = true;
                    continue;
                }
                rows[size] = row;
                positions[size++] = j;
            }
            work.spend(steps + SearchSteps.ROW_TESTED * size * conditions.size());
            if (size == 0)
                continue;
            int[] found = Arrays.copyOf(rows, size);
            int kept = tests().get(i).filter(rows, size);
            for (int j = 0, k = 0; k < kept; j++)
            {
                if (found[j] == rows[k])
                {
                    isRetained[positions[j]] = true;
                    k++;
                }
            }
        }

        List<RowKey> retained = new ArrayList<>();
        for (int i = 0; i < isRetained.length; i++)
        {
            if (isRetained[i])
                retained.add(keys.get(i));
        }
        return retained;
    }

    @Override
    public void close()
    {
        FileUtils.closeQuietly(hits);
        FileUtils.closeQuietly(tests);
        view.close();
        reading.close();
    }
}
