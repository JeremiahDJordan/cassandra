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
package org.apache.cassandra.index.sai.disk.v10;

import java.io.Closeable;
import java.io.IOException;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.BitSet;
import java.util.List;
import javax.annotation.Nullable;
import javax.annotation.concurrent.NotThreadSafe;

import org.apache.cassandra.db.compaction.CompactionInterruptedException;
import org.apache.cassandra.index.sai.IndexContext;
import org.apache.cassandra.index.sai.disk.PostingList;
import org.apache.cassandra.index.sai.disk.RAMStringIndexer;
import org.apache.cassandra.index.sai.disk.TermsIterator;
import org.apache.cassandra.index.sai.disk.json.RowNumbers;
import org.apache.cassandra.index.sai.disk.json.SegmentMerge;
import org.apache.cassandra.index.sai.disk.v10.dict.V10DictionaryReader;
import org.apache.cassandra.index.sai.utils.AbortedOperationException;
import org.apache.cassandra.io.FSReadError;
import org.apache.cassandra.io.sstable.Descriptor;
import org.apache.cassandra.io.util.FileUtils;
import org.apache.cassandra.utils.bytecomparable.ByteComparable;
import org.apache.cassandra.utils.bytecomparable.ByteSourceInverse;
import org.apache.lucene.util.PriorityQueue;

/**
 * Merges the terms of the rows that a compaction copies from format JA segments with those of the rows it analyzes.
 * Terms without a row that is kept are left out.
 */
@NotThreadSafe
public final class V10TermsMerge implements Closeable
{
    private static final int ROWS_PER_CHECK = 1 << 16;

    /** Signals that reading an input segment failed, distinct from writing output index files. */
    public static final class InputReadException extends RuntimeException
    {
        @Nullable
        private final Descriptor sstable;

        public InputReadException(@Nullable Descriptor sstable, Throwable cause)
        {
            super(cause);
            this.sstable = sstable;
        }

        @Nullable
        public Descriptor sstable()
        {
            return sstable;
        }
    }

    private final Runnable checkpoint;
    private final boolean readFrequencies;
    private final List<Input> inputs = new ArrayList<>();
    private final PriorityQueue<Input> byTerm;
    /** The inputs that have the current term. */
    private final List<Input> current = new ArrayList<>();
    private final MergedPostings postings;
    private long expectedTermCount;
    private long totalTermCount;
    private int uncheckedRows;

    /**
     * @param analyzed the terms of the rows that aren't copied
     * @param checkpoint throws to end the merge
     */
    public V10TermsMerge(IndexContext context, List<V10SegmentSources.SourceSegment> segments, RAMStringIndexer analyzed,
                         ByteComparable.Version encodingVersion, boolean readFrequencies, Runnable checkpoint) throws IOException
    {
        this.checkpoint = checkpoint;
        this.readFrequencies = readFrequencies;
        this.byTerm = new PriorityQueue<Input>(segments.size() + 1)
        {
            @Override
            protected boolean lessThan(Input a, Input b)
            {
                return Arrays.compareUnsigned(a.term, b.term) < 0;
            }
        };
        this.postings = new MergedPostings(segments.size() + 1);
        checkpoint.run();
        try
        {
            for (V10SegmentSources.SourceSegment segment : segments)
            {
                segment.markReading();
                SegmentInput input;
                try
                {
                    input = new SegmentInput(segment, segment.openDictionary(context), segment.numbers(), readFrequencies);
                }
                catch (Exception | FSReadError t)
                {
                    throw inputReadError(segment.sstable(), t);
                }
                expectedTermCount += input.dictionary.meta().termCount;
                add(input);
            }
            expectedTermCount += analyzed.termCount();
            if (analyzed.termCount() > 0)
                add(new AnalyzedInput(analyzed.getTermsWithPostings(null, null, encodingVersion), encodingVersion));
        }
        catch (Throwable t)
        {
            close();
            throw t;
        }
    }

    private static RuntimeException inputReadError(@Nullable Descriptor sstable, Throwable t)
    {
        if (t instanceof CompactionInterruptedException)
            throw (CompactionInterruptedException) t;
        if (t instanceof AbortedOperationException)
            throw (AbortedOperationException) t;
        if (t instanceof InputReadException)
            return (InputReadException) t;
        return new InputReadException(sstable, t);
    }

    private void add(Input input)
    {
        inputs.add(input);
        current.add(input);
    }

    /**
     * @return at least the number of terms
     */
    public long expectedTermCount()
    {
        return expectedTermCount;
    }

    /**
     * Goes to the next term.
     *
     * @return whether there is one
     */
    public boolean next() throws IOException
    {
        while (true)
        {
            for (Input input : current)
            {
                if (input.nextTerm())
                    byTerm.add(input);
            }
            current.clear();
            if (byTerm.size() == 0)
                return false;

            current.add(byTerm.pop());
            while (byTerm.size() > 0 && Arrays.equals(byTerm.top().term, term()))
                current.add(byTerm.pop());

            countRow();
            if (postings.start(current))
                return true;
        }
    }

    /**
     * Remaps truncated row IDs from copied source segments into the merged segment's row space.
     *
     * @return the merged truncated rows bitset, or {@code null} if no kept row is truncated
     */
    @Nullable
    public BitSet mergeTruncatedRows(@Nullable BitSet existing)
    {
        BitSet merged = existing;
        for (Input input : inputs)
        {
            if (!(input instanceof SegmentInput))
                continue;
            SegmentInput segInput = (SegmentInput) input;
            if (!segInput.dictionary.meta().hasTruncatedTerms())
                continue;
            segInput.segment.markReading();
            try (PostingList truncPostings = segInput.dictionary.openTruncatedRowsForScan())
            {
                if (truncPostings == null)
                    continue;
                RowNumbers numbers = segInput.numbers;
                int first = numbers.firstRow();
                int end = numbers.endRow();
                int oldRow = first > 0 ? truncPostings.advance(first) : truncPostings.nextPosting();
                while (oldRow < end)
                {
                    countRow();
                    int newRow = numbers.get(oldRow);
                    if (newRow != SegmentMerge.DROPPED)
                    {
                        if (merged == null)
                            merged = new BitSet();
                        merged.set(newRow);
                    }
                    oldRow = truncPostings.nextPosting();
                }
            }
            catch (Exception | FSReadError t)
            {
                throw inputReadError(segInput.segment.sstable(), t);
            }
        }
        return merged != null && !merged.isEmpty() ? merged : null;
    }

    public byte[] term()
    {
        return current.get(0).term;
    }

    /**
     * @return the sum of term frequencies read across all merged postings, exact when frequencies are read
     */
    public long totalTermCount()
    {
        return totalTermCount;
    }

    /**
     * @return the rows of the current term, to be read once
     */
    public PostingList postings()
    {
        return postings;
    }

    private void countRow()
    {
        if (++uncheckedRows < ROWS_PER_CHECK)
            return;
        uncheckedRows = 0;
        checkpoint.run();
    }

    @Override
    public void close()
    {
        FileUtils.closeQuietly(inputs);
    }

    private final class MergedPostings implements PostingList
    {
        private final PriorityQueue<Input> byRow;
        private boolean isStarted;

        private MergedPostings(int maxInputs)
        {
            this.byRow = new PriorityQueue<Input>(maxInputs)
            {
                @Override
                protected boolean lessThan(Input a, Input b)
                {
                    return a.row < b.row;
                }
            };
        }

        /**
         * @return whether the term has a row
         */
        private boolean start(List<Input> inputs) throws IOException
        {
            isStarted = false;
            byRow.clear();
            for (Input input : inputs)
            {
                input.startPostings();
                if (input.row != END_OF_STREAM)
                    byRow.add(input);
            }
            return byRow.size() > 0;
        }

        @Override
        public int nextPosting() throws IOException
        {
            if (isStarted && byRow.size() > 0)
            {
                Input last = byRow.top();
                last.nextRow();
                if (last.row == END_OF_STREAM)
                    byRow.pop();
                else
                    byRow.updateTop();
            }
            isStarted = true;
            countRow();
            if (byRow.size() == 0)
                return END_OF_STREAM;
            Input top = byRow.top();
            if (readFrequencies)
                totalTermCount += top.frequency();
            return top.row;
        }

        @Override
        public int frequency()
        {
            return byRow.top().frequency();
        }

        @Override
        public int size()
        {
            throw new UnsupportedOperationException("The rows are only counted as they are read");
        }

        @Override
        public int advance(int targetRowID)
        {
            throw new UnsupportedOperationException();
        }
    }

    private abstract static class Input implements Closeable
    {
        protected byte[] term;
        protected PostingList postings = PostingList.EMPTY;
        /** The current row in the new segment. */
        protected int row;

        abstract boolean nextTerm() throws IOException;

        /**
         * Opens the postings of the current term and goes to its first row.
         */
        abstract void startPostings() throws IOException;

        abstract void nextRow() throws IOException;

        int frequency()
        {
            return postings.frequency();
        }
    }

    private final class SegmentInput extends Input
    {
        private final V10SegmentSources.SourceSegment segment;
        private final V10DictionaryReader dictionary;
        private final V10DictionaryReader.TermsCursor terms;
        private final RowNumbers numbers;
        private final boolean readFrequencies;

        private SegmentInput(V10SegmentSources.SourceSegment segment, V10DictionaryReader dictionary, RowNumbers numbers, boolean readFrequencies)
        {
            this.segment = segment;
            this.dictionary = dictionary;
            try
            {
                this.terms = dictionary.terms();
            }
            catch (Throwable t)
            {
                dictionary.close();
                throw t;
            }
            this.numbers = numbers;
            this.readFrequencies = readFrequencies;
        }

        @Override
        boolean nextTerm()
        {
            segment.markReading();
            try
            {
                if (!terms.next())
                    return false;
                term = terms.term();
                return true;
            }
            catch (Exception | FSReadError t)
            {
                throw inputReadError(segment.sstable(), t);
            }
        }

        @Override
        void startPostings()
        {
            segment.markReading();
            try
            {
                postings = terms.postings(readFrequencies);
                int first = numbers.firstRow();
                findKeptRow(first > 0 ? postings.advance(first) : postings.nextPosting());
            }
            catch (Exception | FSReadError t)
            {
                throw inputReadError(segment.sstable(), t);
            }
        }

        @Override
        void nextRow()
        {
            segment.markReading();
            try
            {
                findKeptRow(postings.nextPosting());
            }
            catch (Exception | FSReadError t)
            {
                throw inputReadError(segment.sstable(), t);
            }
        }

        @Override
        int frequency()
        {
            segment.markReading();
            try
            {
                return postings.frequency();
            }
            catch (Exception | FSReadError t)
            {
                throw inputReadError(segment.sstable(), t);
            }
        }

        private void findKeptRow(int segmentRow) throws IOException
        {
            int end = numbers.endRow();
            while (segmentRow < end)
            {
                row = numbers.get(segmentRow);
                if (row != SegmentMerge.DROPPED)
                    return;
                countRow();
                segmentRow = postings.nextPosting();
            }
            row = PostingList.END_OF_STREAM;
        }

        @Override
        public void close()
        {
            FileUtils.closeQuietly(terms, dictionary);
        }
    }

    private static final class AnalyzedInput extends Input
    {
        private final TermsIterator terms;
        private final ByteComparable.Version encodingVersion;

        private AnalyzedInput(TermsIterator terms, ByteComparable.Version encodingVersion)
        {
            this.terms = terms;
            this.encodingVersion = encodingVersion;
        }

        @Override
        boolean nextTerm()
        {
            if (!terms.hasNext())
                return false;
            term = ByteSourceInverse.readBytes(terms.next().asComparableBytes(encodingVersion));
            return true;
        }

        @Override
        void startPostings() throws IOException
        {
            postings = terms.postings();
            nextRow();
        }

        @Override
        void nextRow() throws IOException
        {
            row = postings.nextPosting();
        }

        @Override
        public void close() throws IOException
        {
            terms.close();
        }
    }
}
