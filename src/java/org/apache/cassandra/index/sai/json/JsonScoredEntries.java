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
import java.util.AbstractQueue;
import java.util.ArrayList;
import java.util.Iterator;
import java.util.List;
import java.util.PriorityQueue;
import java.util.function.IntPredicate;
import javax.annotation.Nullable;

import org.apache.cassandra.db.ColumnFamilyStore;
import org.apache.cassandra.db.PartitionPosition;
import org.apache.cassandra.db.partitions.ImmutableBTreePartition;
import org.apache.cassandra.db.rows.Row;
import org.apache.cassandra.dht.AbstractBounds;
import org.apache.cassandra.index.json.JsonExpression;
import org.apache.cassandra.index.json.RowDocument;
import org.apache.cassandra.index.json.RowKey;
import org.apache.cassandra.index.json.SortedPlace;
import org.apache.cassandra.index.json.text.After;
import org.apache.cassandra.index.json.text.PartialText;
import org.apache.cassandra.index.json.text.RankedSegment;
import org.apache.cassandra.index.json.text.RankedText;
import org.apache.cassandra.index.json.text.RepeatableWork;
import org.apache.cassandra.index.json.text.RowFilter;
import org.apache.cassandra.index.json.text.ScoredRows;
import org.apache.cassandra.index.json.text.SearchArrays;
import org.apache.cassandra.index.json.text.SearchLimit;
import org.apache.cassandra.index.json.text.TextQuery;
import org.apache.cassandra.index.json.text.WordsAhead;
import org.apache.cassandra.index.json.text.WorstScore;
import org.apache.cassandra.index.sai.disk.json.KeyLookups;
import org.apache.cassandra.index.sai.disk.json.SegmentCondition;
import org.apache.cassandra.index.sai.disk.json.SegmentFilter;
import org.apache.cassandra.index.sai.disk.json.SegmentReader;
import org.apache.cassandra.tracing.Tracing;

/**
 * The hits of a query by score in one view of the index. All segments are searched for the best rows, more than were asked for, as some may be rejected. If they
 * aren't enough, the next search looks for more of those that come after them.
 */
final class JsonScoredEntries extends BatchedEntries
{
    private static final int MAX_BATCH = 4096;
    /** Of a document that is not in the answer. */
    private static final byte[] NO_SCORE = SortedPlace.scoreKey(0);

    private final RankedText ranked;
    /** As {@link #columnsOfPlace}. */
    @Nullable
    private final List<String> columnsOfPlace;
    private final RepeatableWork repeatable;
    private final SearchArrays arrays = new SearchArrays();

    private final int limit;
    private int batch;
    /** The {@link #found} of the last search. */
    @Nullable
    private MergedHits merged;

    /**
     * @param ranges in their order
     * @param limit how many entries are wanted, about
     */
    JsonScoredEntries(ColumnFamilyStore cfs, JsonIndexGroup group, JsonExpression expression, List<AbstractBounds<PartitionPosition>> ranges,
                      @Nullable SortedPlace after, int limit, RepeatableWork work)
    {
        super(cfs, group, expression, ranges, SortedPlace.comparator(false), after, limit, ConditionChoice.Read.RANKED, work);
        this.ranked = expression.rankedText();
        this.columnsOfPlace = group.index.columnsOfTexts(expression.query().sort().search());
        this.repeatable = work;
        this.limit = limit;
        this.batch = firstBatch();
    }

    @Override
    @Nullable
    List<String> columnsOfPlace()
    {
        return columnsOfPlace;
    }

    @Override
    @Nullable
    SegmentCondition hasPlace()
    {
        TextQuery words = expression.query().sort().search().ofAnyWord();
        return words == null ? null : SegmentCondition.text(words, work);
    }

    @Override
    boolean hasExactPlace(SortedPlace place)
    {
        // The postings of the other words can include a document that also matched a chosen word.
        return ranked.best() == null;
    }

    private int firstBatch()
    {
        long reads = conditions.reads(limit);
        return (int) Math.min(MAX_BATCH, reads + reads / 2 + 10);
    }

    @Override
    void startAgain()
    {
        batch = firstBatch();
    }

    /**
     * The searches leave these documents out, because the filter doesn't know all of their values.
     */
    @Override
    List<Found> readNotWhole() throws IOException
    {
        List<Found> all = new ArrayList<>();
        for (JsonIndexView.Segment segment : view.segments())
        {
            for (int row : segment.notWhole())
                addNotWhole(segment.rowKey(row), segment, row, segment.timestamp(row), all);
        }
        for (JsonIndexView.Shard shard : view.shards())
        {
            for (int row : shard.notWhole())
                addNotWhole(shard.documents.rowKey(row), shard, row, shard.documents.timestamp(row), all);
        }
        return all;
    }

    private void addNotWhole(RowKey key, JsonIndexView.Source source, int row, long timestamp, List<Found> all)
    {
        if (!JsonIndexView.isIn(ranges, key.partitionKey))
            return;
        work.readRows(1);
        ImmutableBTreePartition partition = read(key);
        Row current = row(partition, key);
        RowDocument document = current == null ? null : documents.documentOf(key.partitionKey, current);
        boolean hasDocument = document != null && !document.isDeletion();
        if (!hasDocument || document.timestamp() != timestamp)
            rejected(new Found(new SortedPlace(NO_SCORE, key), source, row, timestamp), partition.partitionLevelDeletion(), current);
        // a newer document may have come after the view was taken, so nothing else finds the row
        if (!hasDocument)
            return;
        // an expiring document counts, as it does for all entries
        SortedPlace place = expression.place(key, current, 0, work);
        if (place != null && (after == null || order.compare(place, after) > 0))
            all.add(new Found(place, source, row, timestamp));
    }

    /**
     * The best rows of all segments so far.
     */
    private static final class Best
    {
        private final int limit;
        private final WorstScore worst = new WorstScore();
        /** The lowest one first. */
        private final PriorityQueue<Float> scores;
        private final List<Hits> hits = new ArrayList<>();

        private Best(int limit)
        {
            this.limit = limit;
            this.scores = new PriorityQueue<>(limit + 1);
        }

        /**
         * @param onDisk the segment if it is one on disk
         */
        private void add(RankedSegment segment, @Nullable JsonIndexView.Segment onDisk, @Nullable RowFilter filter, @Nullable After after, Source source, SearchLimit work) throws IOException
        {
            Hits ofSegment = new Hits(source, onDisk);
            try (ScoredRows rows = segment.best(limit, filter, after, worst, work))
            {
                while (rows.next())
                {
                    ofSegment.all.add(new Hit(rows.row(), rows.score()));
                    scores.add(rows.score());
                    if (scores.size() > limit)
                        scores.poll();
                }
            }
            hits.add(ofSegment);
            if (scores.size() == limit)
                worst.raise(scores.peek());
        }
    }

    /**
     * Makes the entry of a row.
     */
    private interface Source
    {
        Found found(int row, byte[] sortKey) throws IOException;
    }

    private static final class Hit
    {
        private final int row;
        private final float score;

        private Hit(int row, float score)
        {
            this.row = row;
            this.score = score;
        }
    }

    /**
     * The hits of one segment, the best first, and those with one score in the order of their keys. A key can be a read of the disk, so only that of the first
     * hit is read, when it is returned or has the same score as the first one of another segment.
     */
    private static final class Hits implements Comparable<Hits>
    {
        private final Source source;
        @Nullable
        private final JsonIndexView.Segment segment;
        private final List<Hit> all = new ArrayList<>();
        private int next;
        @Nullable
        private Found first;

        private Hits(Source source, @Nullable JsonIndexView.Segment segment)
        {
            this.source = source;
            this.segment = segment;
        }

        /**
         * @return how many are left
         */
        private int keepFrom(float needed)
        {
            while (!all.isEmpty() && all.get(all.size() - 1).score < needed)
                all.remove(all.size() - 1);
            return all.size();
        }

        private boolean isEmpty()
        {
            return next == all.size();
        }

        private Found first()
        {
            if (first != null)
                return first;
            try
            {
                first = source.found(all.get(next).row, SortedPlace.scoreKey(all.get(next).score));
                return first;
            }
            catch (IOException e)
            {
                throw new UncheckedIOException(e);
            }
        }

        private Found takeFirst()
        {
            Found taken = first();
            first = null;
            next++;
            return taken;
        }

        @Override
        public int compareTo(Hits other)
        {
            int byScore = Float.compare(other.all.get(other.next).score, all.get(next).score);
            return byScore != 0 ? byScore : first().place.key.compareTo(other.first().place.key);
        }
    }

    /**
     * The best hits of all segments in their order.
     */
    private static final class MergedHits extends AbstractQueue<Found>
    {
        private final PriorityQueue<Hits> segments = new PriorityQueue<>();
        private int left;
        @Nullable
        private Found last;

        private MergedHits(List<Hits> all, int left)
        {
            this.left = left;
            for (Hits hits : all)
            {
                if (!hits.isEmpty())
                    segments.add(hits);
            }
        }

        @Override
        public int size()
        {
            return left;
        }

        @Override
        @Nullable
        public Found peek()
        {
            return left == 0 ? null : segments.peek().first();
        }

        @Override
        @Nullable
        public Found poll()
        {
            if (left == 0)
                return null;
            Hits best = segments.poll();
            last = best.takeFirst();
            left--;
            // which would read the key of the next one
            if (left > 0 && !best.isEmpty())
                segments.add(best);
            return last;
        }

        @Override
        public void clear()
        {
            left = 0;
        }

        @Override
        public boolean offer(Found entry)
        {
            throw new UnsupportedOperationException();
        }

        @Override
        public Iterator<Found> iterator()
        {
            throw new UnsupportedOperationException();
        }
    }

    @Override
    void search() throws IOException
    {
        if (merged != null && merged.last != null)
            after = merged.last.place;
        Best best = new Best(batch);
        // these take the least, and the others can leave out what is worse
        for (SearchedTexts texts : view.texts())
            searchMemory(texts, best);
        askForFilter();
        searchSegments(best);

        int all = 0;
        for (Hits hits : best.hits)
            all += hits.keepFrom(best.worst.get());
        isOver = all < batch;
        askForKeys(best.hits);
        merged = new MergedHits(best.hits, Math.min(all, batch));
        found = merged;
        Tracing.trace("Found {} entries by score in {} segments", found.size(), view.segments().size());
        batch = Math.min(2 * batch, MAX_BATCH);
    }

    /**
     * Asks in all segments at once for what the filter looks up first.
     */
    private void askForFilter() throws IOException
    {
        List<SegmentReader> segments = new ArrayList<>();
        for (JsonIndexView.Segment segment : view.segments())
            segments.add(segment.reader);
        KeyLookups.askForConditions(segments, conditions.lookedUp(), work);
        view.askForEdges(work);
        if (after != null)
            view.askForFirstRowAfter(view.segments(), after.key, work);
    }

    private void askForKeys(List<Hits> all) throws IOException
    {
        List<JsonIndexView.Segment> segments = new ArrayList<>();
        List<int[]> rows = new ArrayList<>();
        for (Hits hits : all)
        {
            if (hits.segment == null || hits.isEmpty())
                continue;
            int[] ofSegment = new int[hits.all.size()];
            for (int i = 0; i < ofSegment.length; i++)
                ofSegment[i] = hits.all.get(i).row;
            segments.add(hits.segment);
            rows.add(ofSegment);
        }
        view.askForKeys(segments, rows);
    }

    private void searchMemory(SearchedTexts texts, Best best) throws IOException
    {
        try (SearchedTexts.Filter filter = texts.filter(conditions.lookedUp(), ranges, work))
        {
            best.add(texts.text().ranked(ranked, (left, right) -> key(texts, left).compareTo(key(texts, right))),
                     null,
                     filter,
                     after == null ? null : after(row -> texts.shard(row).documents.compareTo(texts.rowOfShard(row), after.key) > 0),
                     (row, sortKey) -> {
                         JsonIndexView.Shard shard = texts.shard(row);
                         int ofShard = texts.rowOfShard(row);
                         return new Found(new SortedPlace(sortKey, shard.documents.rowKey(ofShard)), shard, ofShard, shard.documents.timestamp(ofShard));
                     },
                     work);
        }
    }

    private static RowKey key(SearchedTexts texts, int row)
    {
        return texts.shard(row).documents.rowKey(texts.rowOfShard(row));
    }

    private void searchSegments(Best best) throws IOException
    {
        List<JsonIndexView.Segment> segments = view.segments();
        int[][] runs = new int[segments.size()][];
        // before the reads that can begin again, as they are kept
        for (int i = 0; i < runs.length; i++)
            runs[i] = segments.get(i).rowsIn(cfs, work);
        WordsAhead.Runs runsOf = segment -> runs[segment];
        try (WordsAhead ahead = new WordsAhead(view.openTexts(work), view.prefetches(), repeatable))
        {
            for (int i = 0; i < segments.size(); i++)
            {
                JsonIndexView.Segment segment = segments.get(i);
                int[] ofSegment = runsOf.of(i);
                ahead.readRows(i, ranked, runsOf, () -> {
                    searchSegment(segment, ofSegment, best);
                    return null;
                });
            }
        }
    }

    private void searchSegment(JsonIndexView.Segment segment, int[] runs, Best best) throws IOException
    {
        if (runs.length == 0)
            return;
        int firstAfter = after == null ? 0 : segment.firstRowAfter(after.key);
        try (SegmentFilter filter = new SegmentFilter(segment.reader, segment, conditions.lookedUp(), runs, work))
        {
            segment.reader.readText(text -> {
                best.add(text.ranked(ranked, PartialText.fewRows(runs, text.rows()), arrays),
                         segment,
                         filter,
                         after == null ? null : after(row -> row >= firstAfter),
                         (row, sortKey) -> new Found(new SortedPlace(sortKey, segment.rowKey(row)), segment, row, segment.timestamp(row)),
                         work);
                return null;
            });
        }
    }

    private After after(IntPredicate isAfter)
    {
        float score = SortedPlace.score(after.sortKey);
        return new After()
        {
            @Override
            public float score()
            {
                return score;
            }

            @Override
            public boolean isAfter(int row)
            {
                return isAfter.test(row);
            }
        };
    }
}
