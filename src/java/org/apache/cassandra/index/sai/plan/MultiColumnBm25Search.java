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

package org.apache.cassandra.index.sai.plan;

import java.io.Closeable;
import java.io.IOException;
import java.io.UncheckedIOException;
import java.nio.ByteBuffer;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Iterator;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.PriorityQueue;
import javax.annotation.Nullable;

import io.github.jbellis.jvector.graph.NodeQueue;
import io.github.jbellis.jvector.util.BoundedLongHeap;
import org.apache.cassandra.db.PartitionPosition;
import org.apache.cassandra.db.memtable.Memtable;
import org.apache.cassandra.db.rows.Cell;
import org.apache.cassandra.dht.AbstractBounds;
import org.apache.cassandra.index.sai.IndexContext;
import org.apache.cassandra.index.sai.QueryContext;
import org.apache.cassandra.index.sai.SSTableIndex;
import org.apache.cassandra.index.sai.disk.Bm25Postings;
import org.apache.cassandra.index.sai.disk.PostingList;
import org.apache.cassandra.index.sai.disk.PrimaryKeyMap;
import org.apache.cassandra.index.sai.disk.v1.DocLengthsReader;
import org.apache.cassandra.index.sai.disk.v1.Segment;
import org.apache.cassandra.index.sai.iterators.KeyRangeIterator;
import org.apache.cassandra.index.sai.iterators.KeyRangeUnionIterator;
import org.apache.cassandra.index.sai.memory.MemtableIndex;
import org.apache.cassandra.index.sai.utils.PrimaryKey;
import org.apache.cassandra.index.sai.utils.PrimaryKeyListUtil;
import org.apache.cassandra.index.sai.utils.PrimaryKeyWithScore;
import org.apache.cassandra.index.sai.utils.PrimaryKeyWithSortKey;
import org.apache.cassandra.io.sstable.SSTableId;
import org.apache.cassandra.io.util.FileUtils;
import org.apache.cassandra.utils.AbstractIterator;
import org.apache.cassandra.utils.CloseableIterator;
import org.apache.cassandra.utils.Pair;

/**
 * Searches the indexes of the columns of a {@link MultiColumnBm25} ordering, and returns the keys of the rows that can
 * match with an upper bound of their score, from the highest one.
 * <p>
 * The indexes of an SSTable have the same row ids, so the postings of all the columns are read together in the order of
 * the rows. The columns of a row can be in different SSTables and memtables, so the parts of each row are merged by
 * primary key. The bound of a row is its score unless a source has an overwritten or deleted value.
 */
final class MultiColumnBm25Search extends AbstractIterator<PrimaryKeyWithSortKey> implements CloseableIterator<PrimaryKeyWithSortKey>
{
    private static final int INITIAL_CANDIDATES = 256;

    private final MultiColumnBm25 bm25;
    private final IndexContext context;
    private final QueryContext queryContext;
    private final List<Source> sources = new ArrayList<>();

    private int size = 0;
    private float[] scores = new float[INITIAL_CANDIDATES];
    private int[] candidateSources = new int[INITIAL_CANDIDATES];
    private long[] positions = new long[INITIAL_CANDIDATES];
    private NodeQueue queue;

    /**
     * @param context the index of the first column of the ordering
     * @param views the view of the index of each column to search
     * @param keys the sorted keys of the rows to search, or null for all of them
     */
    MultiColumnBm25Search(MultiColumnBm25 bm25,
                          IndexContext context,
                          List<QueryView> views,
                          AbstractBounds<PartitionPosition> keyRange,
                          @Nullable List<PrimaryKey> keys,
                          QueryContext queryContext)
    {
        this.bm25 = bm25;
        this.context = context;
        this.queryContext = queryContext;
        try
        {
            openSources(views, keyRange, keys);
            collectCandidates();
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

    private void openSources(List<QueryView> views, AbstractBounds<PartitionPosition> keyRange, @Nullable List<PrimaryKey> keys) throws IOException
    {
        Map<SSTableId<?>, SSTableIndex[]> sstables = new LinkedHashMap<>();
        Map<Memtable, MemtableIndex[]> memtables = new LinkedHashMap<>();
        for (int i = 0; i < views.size(); i++)
        {
            for (SSTableIndex index : views.get(i).sstableIndexes)
                sstables.computeIfAbsent(index.getSSTable().descriptor.id, id -> new SSTableIndex[views.size()])[i] = index;
            for (MemtableIndex index : views.get(i).memtableIndexes)
                memtables.computeIfAbsent(index.getMemtable(), memtable -> new MemtableIndex[views.size()])[i] = index;
        }

        for (Map.Entry<Memtable, MemtableIndex[]> entry : memtables.entrySet())
            sources.add(new MemtableSource(entry.getKey(), entry.getValue(), keyRange, keys));
        for (Map.Entry<SSTableId<?>, SSTableIndex[]> entry : sstables.entrySet())
        {
            SSTableSource source = new SSTableSource(entry.getKey(), sources.size());
            sources.add(source);
            source.open(entry.getValue(), keyRange, keys);
        }
    }

    private void collectCandidates() throws IOException
    {
        PriorityQueue<Source> remaining = new PriorityQueue<>(Math.max(1, sources.size()), (a, b) -> a.key().compareTo(b.key()));
        for (Source source : sources)
            if (source.advance())
                remaining.add(source);

        MultiColumnBm25.Document merged = bm25.new Document();
        List<Source> parts = new ArrayList<>(sources.size());
        while (!remaining.isEmpty())
        {
            Source first = remaining.poll();
            MultiColumnBm25.Document document = first.document;
            if (!remaining.isEmpty() && first.key().compareTo(remaining.peek().key()) == 0)
            {
                merged.clear();
                merged.merge(document);
                document = merged;
                do
                {
                    Source part = remaining.poll();
                    merged.merge(part.document);
                    parts.add(part);
                }
                while (!remaining.isEmpty() && first.key().compareTo(remaining.peek().key()) == 0);
            }

            float score = document.score();
            if (score != MultiColumnBm25.NO_MATCH)
                addCandidate(first, score);

            parts.add(first);
            for (Source part : parts)
                if (part.advance())
                    remaining.add(part);
            parts.clear();
        }

        for (Source source : sources)
            source.closePostings();

        queue = new NodeQueue(new BoundedLongHeap(Math.max(1, size)), NodeQueue.Order.MAX_HEAP);
        queue.pushMany(new NodeQueue.NodeScoreIterator()
        {
            private int next = 0;

            @Override
            public boolean hasNext()
            {
                return next < size;
            }

            @Override
            public int pop()
            {
                return next++;
            }

            @Override
            public float topScore()
            {
                return scores[next];
            }
        }, size);
    }

    private void addCandidate(Source source, float score)
    {
        if (size == scores.length)
        {
            int capacity = size * 2;
            scores = Arrays.copyOf(scores, capacity);
            candidateSources = Arrays.copyOf(candidateSources, capacity);
            positions = Arrays.copyOf(positions, capacity);
        }
        scores[size] = score;
        candidateSources[size] = source.ordinal;
        positions[size++] = source.savePosition();
    }

    @Override
    protected PrimaryKeyWithSortKey computeNext()
    {
        if (queue.size() == 0)
            return endOfData();

        int candidate = queue.pop();
        return sources.get(candidateSources[candidate]).keyWithScore(positions[candidate], scores[candidate]);
    }

    @Override
    public void close()
    {
        FileUtils.closeQuietly(sources);
    }

    /**
     * Reads the parts of the rows in an SSTable or memtable that have a term of the query, in the order of their keys.
     */
    private abstract class Source implements Closeable
    {
        final int ordinal;
        final MultiColumnBm25.Document document = bm25.new Document();
        private PrimaryKey key;

        Source(int ordinal)
        {
            this.ordinal = ordinal;
        }

        final boolean advance() throws IOException
        {
            key = null;
            document.clear();
            return readNext();
        }

        final PrimaryKey key()
        {
            if (key == null)
                key = readKey();
            return key;
        }

        /** Reads the next row into {@link #document}, and returns false if there is none. */
        abstract boolean readNext() throws IOException;

        abstract PrimaryKey readKey();

        /** Returns what {@link #keyWithScore} needs to return the key of the current row. */
        abstract long savePosition();

        abstract PrimaryKeyWithSortKey keyWithScore(long position, float score);

        void closePostings()
        {
        }

        @Override
        public void close()
        {
            closePostings();
        }
    }

    private final class MemtableSource extends Source
    {
        private final Memtable memtable;
        private final MemtableIndex[] indexes;
        private final Iterator<PrimaryKey> keys;
        @Nullable
        private final KeyRangeIterator matches;
        private final List<PrimaryKey> candidates = new ArrayList<>();
        private PrimaryKey current;

        MemtableSource(Memtable memtable, MemtableIndex[] indexes, AbstractBounds<PartitionPosition> keyRange, @Nullable List<PrimaryKey> keys)
        {
            super(sources.size());
            this.memtable = memtable;
            this.indexes = indexes;
            this.matches = keys == null ? search(keyRange) : null;
            this.keys = keys == null ? matches : keys.iterator();
        }

        private KeyRangeIterator search(AbstractBounds<PartitionPosition> keyRange)
        {
            List<KeyRangeIterator> iterators = new ArrayList<>(bm25.searchedTerms());
            try
            {
                for (int i = 0; i < indexes.length; i++)
                    if (indexes[i] != null)
                        for (Pair<ByteBuffer, Expression> term : bm25.columns.get(i).termExpressions())
                            iterators.add(indexes[i].search(queryContext, term.right, keyRange));
                return KeyRangeUnionIterator.build(iterators);
            }
            catch (Throwable t)
            {
                FileUtils.closeQuietly(iterators);
                throw t;
            }
        }

        @Override
        boolean readNext()
        {
            while (keys.hasNext())
            {
                queryContext.checkpoint();
                current = keys.next();
                for (int i = 0; i < indexes.length; i++)
                {
                    if (indexes[i] == null)
                        continue;
                    Cell<?> cell = memtable.getCellForKey(current.partitionKey(), current.clustering(), bm25.columns.get(i).context.getDefinition());
                    if (cell != null && !cell.isTombstone())
                        document.addValue(i, current, cell.buffer());
                }
                if (!document.isEmpty())
                    return true;
                document.clear();
            }
            return false;
        }

        @Override
        PrimaryKey readKey()
        {
            return current;
        }

        @Override
        long savePosition()
        {
            candidates.add(current);
            return candidates.size() - 1;
        }

        @Override
        PrimaryKeyWithSortKey keyWithScore(long position, float score)
        {
            return new PrimaryKeyWithScore(context, memtable, candidates.get((int) position), score);
        }

        @Override
        void closePostings()
        {
            FileUtils.closeQuietly(matches);
        }
    }

    private final class SSTableSource extends Source
    {
        private final SSTableId<?> id;
        private final List<TermCursor> cursors = new ArrayList<>();
        private final List<DocLengthsReader> lengths = new ArrayList<>();
        private PrimaryKeyMap keyMap;
        // The sorted ids of the rows to search, or null for all of them
        @Nullable
        private long[] rows;
        private int nextRow = 0;
        private long current;

        SSTableSource(SSTableId<?> id, int ordinal)
        {
            super(ordinal);
            this.id = id;
        }

        void open(SSTableIndex[] indexes, AbstractBounds<PartitionPosition> keyRange, @Nullable List<PrimaryKey> keys) throws IOException
        {
            for (int i = 0; i < indexes.length; i++)
            {
                if (indexes[i] == null)
                    continue;

                queryContext.addSstablesHit(1);
                if (keyMap == null)
                {
                    keyMap = indexes[i].getSSTableContext().primaryKeyMapFactory().newPerSSTablePrimaryKeyMap();
                    if (keys != null)
                        rows = rowsOf(keys, indexes);
                }
                if (rows != null && rows.length == 0)
                    return;

                for (Segment segment : indexes[i].getSegments())
                    if (segment.intersects(keyRange))
                        openPostings(i, segment);
            }
        }

        private long[] rowsOf(List<PrimaryKey> keys, SSTableIndex[] indexes)
        {
            PrimaryKey min = null;
            PrimaryKey max = null;
            for (SSTableIndex index : indexes)
            {
                if (index == null)
                    continue;
                for (Segment segment : index.getSegments())
                {
                    min = min == null || min.compareTo(segment.metadata.minKey) > 0 ? segment.metadata.minKey : min;
                    max = max == null || max.compareTo(segment.metadata.maxKey) < 0 ? segment.metadata.maxKey : max;
                }
            }
            if (min == null)
                return new long[0];

            List<PrimaryKey> inRange = PrimaryKeyListUtil.getKeysInRange(keys, min, max);
            long[] found = new long[inRange.size()];
            int count = 0;
            for (int i = 0; i < found.length; i++)
            {
                queryContext.checkpointPeriodically(i);
                long row = keyMap.exactRowIdOrInvertedCeiling(inRange.get(i));
                if (row >= 0)
                    found[count++] = row;
            }
            return Arrays.copyOf(found, count);
        }

        private void openPostings(int column, Segment segment) throws IOException
        {
            queryContext.addSegmentsHit(1);
            Bm25Postings searcher = (Bm25Postings) segment.getIndexSearcher();
            DocLengthsReader segmentLengths = null;
            List<ByteBuffer> terms = bm25.columns.get(column).terms();
            for (int term = 0; term < terms.size(); term++)
            {
                queryContext.checkpoint();
                PostingList postings = searcher.bm25Postings(terms.get(term), queryContext);
                if (postings == null)
                    continue;

                TermCursor cursor = new TermCursor(column, term, postings, segment.metadata.segmentRowIdOffset);
                cursors.add(cursor);
                cursor.next();
                if (segmentLengths == null)
                {
                    segmentLengths = searcher.docLengths();
                    lengths.add(segmentLengths);
                }
                cursor.lengths = segmentLengths;
            }
        }

        @Override
        boolean readNext() throws IOException
        {
            while (true)
            {
                queryContext.checkpoint();
                long next = Long.MAX_VALUE;
                for (int i = 0; i < cursors.size(); i++)
                    next = Math.min(next, cursors.get(i).row);
                if (next == Long.MAX_VALUE)
                    return false;

                if (rows != null)
                {
                    int found = Arrays.binarySearch(rows, nextRow, rows.length, next);
                    if (found < 0)
                    {
                        nextRow = ~found;
                        if (nextRow == rows.length)
                            return false;
                        for (int i = 0; i < cursors.size(); i++)
                            cursors.get(i).advance(rows[nextRow]);
                        continue;
                    }
                    nextRow = found + 1;
                }

                current = next;
                readRow();
                return true;
            }
        }

        /** The cursors of a column are next to each other, and only those of one of its segments can have the row. */
        private void readRow() throws IOException
        {
            int i = 0;
            while (i < cursors.size())
            {
                TermCursor cursor = cursors.get(i++);
                if (cursor.row != current)
                    continue;

                int column = cursor.column;
                int[] frequencies = new int[bm25.columns.get(column).terms().size()];
                int length = cursor.lengths.get(Math.toIntExact(current - cursor.offset));
                frequencies[cursor.term] = cursor.postings.frequency();
                cursor.next();
                for (; i < cursors.size() && cursors.get(i).column == column; i++)
                {
                    cursor = cursors.get(i);
                    if (cursor.row != current)
                        continue;
                    frequencies[cursor.term] = cursor.postings.frequency();
                    cursor.next();
                }
                document.add(column, frequencies, length);
            }
        }

        @Override
        PrimaryKey readKey()
        {
            return keyMap.primaryKeyFromRowId(current);
        }

        @Override
        long savePosition()
        {
            return current;
        }

        @Override
        PrimaryKeyWithSortKey keyWithScore(long position, float score)
        {
            return new PrimaryKeyWithScore(context, id, keyMap.primaryKeyFromRowId(position), score, false);
        }

        @Override
        void closePostings()
        {
            FileUtils.closeQuietly(cursors);
            FileUtils.closeQuietly(lengths);
            cursors.clear();
            lengths.clear();
        }

        @Override
        public void close()
        {
            super.close();
            FileUtils.closeQuietly(keyMap);
        }
    }

    /** The postings of a term in a segment of the index of a column. */
    private static final class TermCursor implements Closeable
    {
        private final int column;
        private final int term;
        private final PostingList postings;
        private final long offset;
        private DocLengthsReader lengths;
        private long row;

        TermCursor(int column, int term, PostingList postings, long offset)
        {
            this.column = column;
            this.term = term;
            this.postings = postings;
            this.offset = offset;
        }

        void next() throws IOException
        {
            setRow(postings.nextPosting());
        }

        void advance(long target) throws IOException
        {
            if (row >= target)
                return;
            long posting = target - offset;
            setRow(posting >= PostingList.END_OF_STREAM ? PostingList.END_OF_STREAM : postings.advance((int) posting));
        }

        private void setRow(int posting)
        {
            row = posting == PostingList.END_OF_STREAM ? Long.MAX_VALUE : offset + posting;
        }

        @Override
        public void close() throws IOException
        {
            postings.close();
        }
    }
}
