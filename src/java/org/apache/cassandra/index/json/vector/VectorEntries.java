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

package org.apache.cassandra.index.json.vector;

import java.io.IOException;
import java.io.UncheckedIOException;
import java.nio.ByteBuffer;
import java.util.ArrayDeque;
import java.util.ArrayList;
import java.util.HashSet;
import java.util.List;
import java.util.Queue;
import java.util.Set;
import java.util.TreeMap;
import javax.annotation.Nullable;

import io.github.jbellis.jvector.util.Bits;
import org.apache.cassandra.cql3.Operator;
import org.apache.cassandra.db.ClusteringComparator;
import org.apache.cassandra.db.ColumnFamilyStore;
import org.apache.cassandra.db.DataRange;
import org.apache.cassandra.db.DeletionTime;
import org.apache.cassandra.db.PartitionPosition;
import org.apache.cassandra.db.PartitionRangeReadCommand;
import org.apache.cassandra.db.ReadExecutionController;
import org.apache.cassandra.db.SinglePartitionReadCommand;
import org.apache.cassandra.db.Slices;
import org.apache.cassandra.db.filter.ANNOptions;
import org.apache.cassandra.db.filter.ClusteringIndexSliceFilter;
import org.apache.cassandra.db.filter.ColumnFilter;
import org.apache.cassandra.db.filter.DataLimits;
import org.apache.cassandra.db.filter.RowFilter;
import org.apache.cassandra.db.marshal.VectorType;
import org.apache.cassandra.db.partitions.ImmutableBTreePartition;
import org.apache.cassandra.db.rows.Row;
import org.apache.cassandra.db.rows.UnfilteredRowIterator;
import org.apache.cassandra.dht.AbstractBounds;
import org.apache.cassandra.index.json.AbstractJsonIndex;
import org.apache.cassandra.index.json.FilteredKeys;
import org.apache.cassandra.index.json.JsonExpression;
import org.apache.cassandra.index.json.RowKey;
import org.apache.cassandra.index.json.SortedEntries;
import org.apache.cassandra.index.json.SortedPlace;
import org.apache.cassandra.index.json.query.Filter;
import org.apache.cassandra.index.json.text.SearchLimit;
import org.apache.cassandra.index.sai.IndexContext;
import org.apache.cassandra.index.sai.QueryContext;
import org.apache.cassandra.index.sai.plan.Expression;
import org.apache.cassandra.index.sai.plan.Orderer;
import org.apache.cassandra.index.sai.plan.QueryController;
import org.apache.cassandra.index.sai.utils.PrimaryKey;
import org.apache.cassandra.index.sai.utils.PrimaryKeyWithScore;
import org.apache.cassandra.index.sai.utils.PrimaryKeyWithSortKey;
import org.apache.cassandra.tracing.Tracing;
import org.apache.cassandra.utils.CloseableIterator;

/**
 * The rows nearest to the vector of a query that match its filter. The two indexes have only the primary keys in common, as the document and
 * the vector of a row can be in different sstables. If the filter lets few keys through, all their vectors are compared. If it lets some more
 * through, the vector index searches these. Otherwise it is searched without the filter, whose index then tests the candidates.
 * <p>
 * The scores of the vector index only say which row to read next, as the place of a row is computed from what it has.
 */
public final class VectorEntries implements SortedEntries
{
    /** Up to so many keys all vectors are compared in full, or up to so many for each row wanted. */
    private static final int EXACT_KEYS = 1000;
    private static final int EXACT_KEYS_FOR_ONE_ROW = 10;
    /** How many keys can be listed and looked up in the vector index in the time that a candidate of a search without the filter takes. */
    private static final int KEYS_FOR_ONE_CANDIDATE = 8;
    /** The filter is applied first if so many times the expected number of candidates didn't have enough rows. */
    private static final int MAX_EXCESS = 4;
    private static final int MIN_CANDIDATES = 1000;

    /** Unless the query has a number, so many candidates are asked for each row wanted, as a graph misses too many rows when it is searched for no more than are wanted. */
    private static final int WINDOW_FOR_ONE_ROW = 8;
    private static final int MIN_WINDOW = 150;

    /** For the limit of the work, to compare the full vector of a candidate. */
    private static final int STEPS_PER_CANDIDATE = 1000;
    /** To compare the compressed vector of a node of a graph, with all else that a search does for it. */
    private static final int STEPS_PER_NODE = 70;
    private static final int NODES_COUNTED_AT_ONCE = 256;
    /** To look a key up in the segments of the vector index. */
    private static final int STEPS_PER_KEY = 100;

    private static final int FIRST_BATCH = 32;
    private static final int MAX_BATCH = 1024;
    private static final int MAX_SEARCH_LIMIT = 1000;
    /** A score of the vector index is a sum of floats in another order, or it is computed from a compressed vector. */
    private static final float SCORE_ERROR = 1e-5f;
    private static final float APPROXIMATE_SCORE_ERROR = 1e-2f;

    private static final class Candidate
    {
        private final RowKey key;
        /** The score of the row is between them, unless it has a newer vector. */
        private final float minScore;
        private final float maxScore;

        private Candidate(RowKey key, PrimaryKeyWithScore found, float error)
        {
            this.key = key;
            this.minScore = found.indexScore - error;
            this.maxScore = found.indexScore + error;
        }
    }

    private final ColumnFamilyStore cfs;
    private final JsonExpression expression;
    private final VectorColumn vector;
    private final ByteBuffer query;
    private final ColumnFilter columns;
    private final List<AbstractBounds<PartitionPosition>> ranges;
    private final int limit;
    private final int window;
    private final long nowInSec;
    private final SearchLimit work;

    /** {@code null} if every document matches, or when all keys have been listed. */
    @Nullable
    private FilteredKeys filter;
    /** Whether so many candidates were refused that the keys of the filter were listed after all, and whether only these are searched. */
    private boolean hasListed;
    private boolean isSearchOfListed;
    /** Whether the keys are so few that the nearest rows have to be found. */
    private boolean isExact;
    /** Whether the scores of all candidates are near those of the rows. If one can be far, a later candidate can be better than the next. */
    private boolean hasNearScores;
    private final float scale;
    /** The keys of the filter as far as they were listed. */
    private final List<PrimaryKey> listed = new ArrayList<>();
    /** The part of the documents that match, about. */
    private double share = 1;
    private long tested;

    @Nullable
    private QueryController controller;
    @Nullable
    private CloseableIterator<PrimaryKeyWithSortKey> search;
    /** Those that passed the filter, the best first. */
    private final Queue<Candidate> candidates = new ArrayDeque<>();
    private int batch = FIRST_BATCH;
    /** How many of them are looked for if the query has set a number. The search goes on after them only as long as rows are missing. */
    private int candidatesLeft;
    private final Set<RowKey> read = new HashSet<>();

    /** The rows that were read and match. */
    private final TreeMap<SortedPlace, Entry> found = new TreeMap<>(SortedPlace.comparator(false));
    /** The last entry given, by this search or an earlier one. A row that is found too late for its place is missed. */
    @Nullable
    private SortedPlace last;
    private int wanted;
    /** The last of the wanted entries, when there are enough. */
    @Nullable
    private SortedPlace cutoff;
    /** For candidates that are as good as the last row wanted. */
    private int readsLeft;

    /**
     * @param columns with the document and the vector
     * @param ranges sorted and without overlaps
     * @param after the place of the last entry that was used of an earlier search for the same page, {@code null} for the first search
     * @param searches of the query on this node, which share the candidates that it sets
     * @param limit the rows that are wanted, after which there can be more entries
     */
    public VectorEntries(ColumnFamilyStore cfs, AbstractJsonIndex index, JsonExpression expression, VectorColumn vector, ColumnFilter columns,
                         List<AbstractBounds<PartitionPosition>> ranges, @Nullable SortedPlace after, int searches, int limit, long nowInSec, SearchLimit work)
    {
        this.cfs = cfs;
        this.expression = expression;
        this.vector = vector;
        float[] query = expression.query().sort().vector();
        this.query = ((VectorType<?>) vector.column.type).decomposeAsFloat(query);
        this.scale = vector.scale(query);
        this.columns = columns;
        this.ranges = ranges;
        this.last = after;
        this.limit = limit;
        int candidates = expression.query().sort().candidates();
        this.candidatesLeft = candidates > 0 ? Math.max(limit, (candidates + searches - 1) / searches) : Integer.MAX_VALUE;
        this.window = candidates > 0 ? candidatesLeft : Math.max(limit, Math.min(MAX_SEARCH_LIMIT, Math.max(MIN_WINDOW, WINDOW_FOR_ONE_ROW * limit)));
        this.nowInSec = nowInSec;
        this.work = work;
        this.wanted = limit;
        this.readsLeft = 2 * limit + FIRST_BATCH;

        Filter.Kind kind = expression.query().filter().kind();
        this.filter = kind == Filter.Kind.EVERY_DOCUMENT ? null : index.filteredKeys(expression, ranges, work);
        if (kind == Filter.Kind.NOTHING)
            return;
        try
        {
            start();
        }
        catch (Throwable t)
        {
            close();
            throw t;
        }
    }

    private void start()
    {
        try
        {
            if (filter != null)
            {
                // an estimate of 0 doesn't mean that there are none
                long expected = Math.max(1, filter.expected());
                long documents = Math.max(expected, filter.documents());
                share = (double) expected / documents;
                Tracing.trace("The filter lets about {} of {} documents through", expected, documents);
                // without the filter there are window * documents / keys candidates
                int maxKeys = (int) Math.min(QueryController.maxFilterThenSortKeys(), Math.max(exactKeys(), Math.sqrt((double) KEYS_FOR_ONE_CANDIDATE * window * documents)));
                if (expected <= maxKeys && searchListed(maxKeys))
                    return;
            }
            controller = controller(ANNOptions.NONE);
            search = controller.getTopKRows((Expression) null, searchLimit());
            hasNearScores = vector.hasNearScores();
        }
        catch (IOException e)
        {
            throw new UncheckedIOException(e);
        }
    }

    private int exactKeys()
    {
        return Math.max(EXACT_KEYS, EXACT_KEYS_FOR_ONE_ROW * limit);
    }

    private int searchLimit()
    {
        return (int) Math.max(window, Math.min(MAX_SEARCH_LIMIT, window / share));
    }

    /**
     * Searches among the keys of the filter only.
     *
     * @return false if they are too many
     */
    private boolean searchListed(int maxKeys) throws IOException
    {
        PrimaryKey.Factory factory = PrimaryKey.factory(cfs.metadata().comparator, vector.index.getIndexContext().indexFeatureSet());
        RowKey key;
        while (listed.size() <= maxKeys && (key = filter.next()) != null)
            listed.add(factory.create(key.partitionKey, key.clustering(cfs.metadata().comparator)));
        if (listed.size() > maxKeys)
        {
            Tracing.trace("The filter lets more than {} keys through", maxKeys);
            // they are listed on from there the second time
            if (hasListed)
                listed.clear();
            return false;
        }

        Tracing.trace("The filter lets {} keys through", listed.size());
        closeSearch();
        closeFilter();
        isSearchOfListed = true;
        batch = FIRST_BATCH;
        if (listed.isEmpty())
            return true;
        isExact = listed.size() <= exactKeys();
        if (isExact)
        {
            readsLeft = Integer.MAX_VALUE; // those with the same vector are in the order of their tokens
            candidatesLeft = Integer.MAX_VALUE;
        }
        controller = controller(isExact ? ANNOptions.create(listed.size(), null) : ANNOptions.NONE);
        search = controller.getTopKRows(listed, window);
        hasNearScores = vector.hasNearScores();
        return true;
    }

    private QueryController controller(ANNOptions options)
    {
        AbstractBounds<PartitionPosition> first = ranges.get(0);
        AbstractBounds<PartitionPosition> all = ranges.size() == 1 ? first : AbstractBounds.bounds(first.left, first.isStartInclusive(), ranges.get(ranges.size() - 1).right,
                                                                                                    ranges.get(ranges.size() - 1).isEndInclusive());
        PartitionRangeReadCommand command = PartitionRangeReadCommand.create(cfs.metadata(), nowInSec, columns, RowFilter.none(), DataLimits.cqlLimits(limit),
                                                                             new DataRange(all, new ClusteringIndexSliceFilter(Slices.ALL, false)), null, false);
        IndexContext context = vector.index.getIndexContext();
        QueryContext queryContext = new QueryContext(command)
        {
            @Override
            public void checkpoint()
            {
                // also called while keys are looked up
                work.spend(STEPS_PER_KEY);
            }

            private int nodes;
            private int sstables;

            @Override
            public void addSstablesHit(long count)
            {
                super.addSstablesHit(count);
                sstables += count;
                work.countSSTables(sstables);
            }

            @Override
            public Bits limitAnnSearch(Bits acceptBits)
            {
                return node -> {
                    if (++nodes % NODES_COUNTED_AT_ONCE == 0)
                        work.spend(STEPS_PER_NODE * NODES_COUNTED_AT_ONCE);
                    return acceptBits.get(node);
                };
            }
        };
        return new QueryController(cfs, command, new Orderer(context, Operator.ANN, query.duplicate(), options), context.indexFeatureSet(), queryContext, null);
    }

    @Override
    @Nullable
    public Entry next() throws IOException
    {
        while (!isSettled())
            read(candidates.remove().key);

        if (found.isEmpty())
            return null;
        Entry next = found.pollFirstEntry().getValue();
        last = next.place;
        if (wanted > 1)
            wanted--;
        else
            cutoff = found.isEmpty() ? null : found.firstKey();
        return next;
    }

    /**
     * The vector index rates the best candidates of each segment by their full vectors, so among these the best rows are exact. A row that isn't
     * among them can be found later or never.
     *
     * @return whether the rows wanted are there and as good as the next candidate can be
     */
    private boolean isSettled() throws IOException
    {
        while (candidates.isEmpty() && search != null)
        {
            if (candidatesLeft <= 0 && found.size() >= wanted)
                return true;
            nextCandidates();
        }
        if (candidates.isEmpty())
            return true;
        if (cutoff == null)
            return false;
        float score = SortedPlace.score(cutoff.sortKey);
        if (score >= candidates.peek().maxScore)
            return true;
        // many rows can have the same vector
        return score >= candidates.peek().minScore && readsLeft-- <= 0;
    }

    private void nextCandidates() throws IOException
    {
        if (filter != null && !hasListed && tested > MAX_EXCESS * Math.max(MIN_CANDIDATES, window / share))
        {
            Tracing.trace("{} candidates had {} rows that match", tested, found.size());
            hasListed = true;
            if (searchListed(QueryController.maxFilterThenSortKeys()))
                return;
        }

        // no more than are likely to be enough, and with each batch more than that, as the next ones can match less often than others
        int missing = Math.max(candidatesLeft, wanted - found.size());
        int size = (int) Math.min(batch, Math.ceil(missing / (filter == null ? 1 : share)) * (batch / FIRST_BATCH));
        List<Candidate> next = new ArrayList<>(size);
        while (next.size() < size && search.hasNext())
        {
            work.spend(STEPS_PER_CANDIDATE);
            Candidate candidate = candidate((PrimaryKeyWithScore) search.next());
            if (read.contains(candidate.key) || RowKey.rangeOf(ranges, candidate.key.partitionKey) < 0)
                continue;
            next.add(candidate);
        }
        if (!search.hasNext())
            closeSearch();
        batch = Math.min(2 * batch, MAX_BATCH);
        if (filter == null || isSearchOfListed)
        {
            candidates.addAll(next);
            candidatesLeft -= next.size();
            return;
        }

        tested += next.size();
        List<RowKey> keys = new ArrayList<>(next.size());
        for (Candidate candidate : next)
            keys.add(candidate.key);
        keys.sort(null);
        Set<RowKey> retained = new HashSet<>(filter.retain(keys));
        for (Candidate candidate : next)
        {
            if (retained.contains(candidate.key))
                candidates.add(candidate);
        }
        candidatesLeft -= candidates.size();
    }

    private Candidate candidate(PrimaryKeyWithScore found)
    {
        float error;
        if (!hasNearScores && isExact)
            error = Float.POSITIVE_INFINITY; // all rows are read
        else if (!hasNearScores)
            error = APPROXIMATE_SCORE_ERROR * Math.max(1, Math.abs(found.indexScore));
        else if (vector.isDistance())
            error = SCORE_ERROR * found.indexScore; // that of a large distance is a very small number
        else
            error = SCORE_ERROR * Math.max(scale, Math.abs(found.indexScore));
        return new Candidate(RowKey.of(found.partitionKey(), found.clustering(), cfs.metadata().comparator), found, error);
    }

    private void read(RowKey key)
    {
        if (!read.add(key))
            return;
        work.readRows(1);
        ClusteringComparator comparator = cfs.metadata().comparator;
        SinglePartitionReadCommand command = SinglePartitionReadCommand.create(cfs.metadata(), nowInSec, key.partitionKey, columns, key.filter(comparator));
        Row row;
        try (ReadExecutionController execution = command.executionController();
             UnfilteredRowIterator partition = command.queryMemtableAndDisk(cfs, execution))
        {
            row = ImmutableBTreePartition.create(partition).getRow(key.clustering(comparator));
        }
        SortedPlace place = row == null ? null : expression.place(key, row, nowInSec, work);
        // the place of a row that was given already is only known from the row itself
        if (place != null && (last == null || SortedPlace.comparator(false).compare(place, last) > 0))
        {
            if (found.put(place, new Entry(place)) != null)
                return;
            if (found.size() == wanted)
                cutoff = found.lastKey();
            else if (cutoff != null && found.comparator().compare(place, cutoff) < 0)
                cutoff = found.lowerKey(cutoff);
        }
    }

    private void closeSearch()
    {
        CloseableIterator<PrimaryKeyWithSortKey> search = this.search;
        QueryController controller = this.controller;
        this.search = null;
        this.controller = null;
        try
        {
            if (search != null)
                search.close();
        }
        finally
        {
            if (controller != null)
                controller.finish();
        }
    }

    private void closeFilter()
    {
        FilteredKeys filter = this.filter;
        this.filter = null;
        if (filter != null)
            filter.close();
    }

    /**
     * The row has changed since it was read here. Neither index has something to learn from that.
     */
    @Override
    public void rejected(Entry entry, DeletionTime partitionDeletion, @Nullable Row row)
    {
    }

    @Override
    public void close()
    {
        try
        {
            closeSearch();
        }
        finally
        {
            closeFilter();
        }
    }
}
