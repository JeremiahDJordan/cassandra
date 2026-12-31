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
import java.util.List;
import javax.annotation.Nullable;
import javax.annotation.concurrent.NotThreadSafe;

import org.apache.cassandra.index.sai.IndexContext;
import org.apache.cassandra.index.sai.QueryContext;
import org.apache.cassandra.index.sai.SSTableIndex;
import org.apache.cassandra.index.sai.disk.CompactedRows;
import org.apache.cassandra.index.sai.disk.format.IndexComponentType;
import org.apache.cassandra.index.sai.disk.format.IndexComponents;
import org.apache.cassandra.index.sai.disk.format.Version;
import org.apache.cassandra.index.sai.disk.io.IndexFileUtils;
import org.apache.cassandra.index.sai.disk.io.IndexInputReader;
import org.apache.cassandra.index.sai.disk.json.RowNumbers;
import org.apache.cassandra.index.sai.disk.v1.DocLengthsReader;
import org.apache.cassandra.index.sai.disk.v1.Segment;
import org.apache.cassandra.index.sai.disk.v1.SegmentMetadata;
import org.apache.cassandra.index.sai.disk.v10.dict.V10DictionaryReader;
import org.apache.cassandra.index.sai.disk.v10.dict.V10SegmentMeta;
import org.apache.cassandra.index.sai.utils.PrimaryKey;
import org.apache.cassandra.index.sai.utils.SAICodecUtils;
import org.apache.cassandra.io.sstable.Descriptor;
import org.apache.cassandra.io.sstable.format.SSTableReader;
import org.apache.cassandra.io.util.FileHandle;
import org.apache.cassandra.io.util.FileUtils;
import org.apache.lucene.codecs.CodecUtil;
import org.apache.lucene.index.CorruptIndexException;
import org.apache.lucene.store.ChecksumIndexInput;

/**
 * The format JA segments of a literal index that a compaction reads. The terms of a row are copied from them if exactly
 * one sstable can have its value. Deletions and expired cells need no more than that, as only rows that still have a value
 * are looked up, and a cell is either kept as it is or removed. That isn't so for the cells of a non-frozen collection.
 */
@NotThreadSafe
public final class V10SegmentSources implements Closeable
{
    /** How many terms can be read from a dictionary in the time that a row takes to be added, without its terms. */
    private static final int TERMS_PER_ROW = 4;

    private final IndexContext context;
    private final CompactedRows rows;
    private final int literalPrefixBytes;
    /** For each sstable, {@code null} if none of its rows can have a value. */
    private final Source[] sources;
    @Nullable
    private Descriptor lastReadSSTable;

    private V10SegmentSources(IndexContext context, CompactedRows rows, int literalPrefixBytes)
    {
        this.context = context;
        this.rows = rows;
        this.literalPrefixBytes = literalPrefixBytes;
        this.sources = new Source[rows.sstables().size()];
    }

    /**
     * @param keyCount an estimate of the number of partitions that are written
     * @return {@code null} if the index has to be built from the rows, or that is faster
     */
    @Nullable
    public static V10SegmentSources open(IndexComponents.ForWrite components, CompactedRows rows, long keyCount)
    {
        IndexContext context = components.context();
        if (components.version() != Version.JA || !context.isLiteral() || context.hasPositions()
            || !V10PresentRows.supports(components) || (context.isAnalyzed() && !V10OnDiskFormat.supportsBM25(context)))
            return null;

        int literalPrefixBytes = context.usesLiteralPrefix(components.version()) ? IndexContext.literalPrefixBytes() : 0;
        V10SegmentSources opened = new V10SegmentSources(context, rows, literalPrefixBytes);
        try
        {
            if (opened.openSources(keyCount))
                return opened;
        }
        catch (Throwable t)
        {
            FileUtils.closeQuietly(opened);
            throw t;
        }
        opened.close();
        return null;
    }

    private boolean openSources(long keyCount)
    {
        for (int i = 0; i < sources.length; i++)
        {
            SSTableReader sstable = rows.sstables().get(i);
            if (!sstable.header.columns().contains(context.getDefinition()))
                continue;
            SSTableIndex index = context.getView().getSSTableIndex(sstable.descriptor);
            if (index == null || index.getVersion() != Version.JA || context.hasFailedMerge(sstable.descriptor) || !index.reference())
                return false;
            lastReadSSTable = sstable.descriptor;
            sources[i] = new Source(this, index);
            sources[i].open();
            for (SourceSegment segment : sources[i].segments)
            {
                int segmentPrefixBytes = segment.truncatedPrefixBytes();
                if (segmentPrefixBytes != 0 && segmentPrefixBytes != literalPrefixBytes)
                    return false;
            }
        }
        if (!isCopyFaster(keyCount))
            return false;
        for (int i = 0; i < sources.length; i++)
        {
            if (sources[i] != null)
            {
                lastReadSSTable = sources[i].index.getSSTable().descriptor;
                if (!rows.open(i, sources[i].index.getSSTableContext()))
                    return false;
            }
        }
        return true;
    }

    /**
     * The merge reads all terms of the segments, even if only a few of their rows are written, as when a compaction splits
     * them among many sstables. Analyzing a term takes about as long as reading one.
     */
    private boolean isCopyFaster(long keyCount)
    {
        long sourceKeys = 0;
        long termsToRead = 0;
        long termsToAnalyze = 0;
        for (int i = 0; i < sources.length; i++)
        {
            sourceKeys += rows.keyCount(i);
            if (sources[i] == null)
                continue;
            for (SourceSegment segment : sources[i].segments)
            {
                SegmentMetadata metadata = segment.segment.metadata;
                termsToRead += V10SegmentMeta.termCount(metadata.componentMetadatas.get(IndexComponentType.TERMS_DATA));
                termsToAnalyze += metadata.totalTermCount + TERMS_PER_ROW * metadata.numRows;
            }
        }
        // the estimate for one of several sstables is 0 if there are only a few wide partitions
        double share = Math.min(1.0, (double) Math.max(1, keyCount) / sourceKeys);
        return termsToRead > 0 && termsToRead <= termsToAnalyze * share;
    }

    /**
     * @param key of a row with a value, not before that of an earlier call
     * @return the segment to copy the terms of the row from, which is at that row, or {@code null} if it has to be analyzed
     */
    @Nullable
    public SourceSegment find(PrimaryKey key)
    {
        Source found = null;
        long foundRow = CompactedRows.NOT_FOUND;
        for (int i = 0; i < sources.length; i++)
        {
            if (sources[i] == null)
                continue;
            lastReadSSTable = sources[i].index.getSSTable().descriptor;
            long row = rows.find(i, key);
            if (row == CompactedRows.NOT_FOUND || !sources[i].mayHaveValue(row))
                continue;
            if (found != null)
                return null;
            found = sources[i];
            foundRow = row;
        }
        return found == null || found.presentRows == null ? null : found.segment(foundRow);
    }

    /**
     * @return the segments that rows have been copied from
     */
    public List<SourceSegment> copiedSegments()
    {
        List<SourceSegment> copied = new ArrayList<>();
        for (Source source : sources)
        {
            if (source == null)
                continue;
            for (SourceSegment segment : source.segments)
            {
                if (!segment.numbers.isEmpty())
                    copied.add(segment);
            }
        }
        return copied;
    }

    /**
     * Forgets the rows that have been copied, which are written.
     */
    public void clearCopied()
    {
        for (SourceSegment segment : copiedSegments())
            segment.numbers = new RowNumbers();
    }

    public List<SSTableReader> sstables()
    {
        return rows.sstables();
    }

    @Nullable
    public Descriptor lastReadSSTable()
    {
        return lastReadSSTable;
    }

    void recordRead(Descriptor sstable)
    {
        lastReadSSTable = sstable;
    }

    public void throwIfStopRequested()
    {
        rows.throwIfStopRequested();
    }

    @Override
    public void close()
    {
        for (int i = 0; i < sources.length; i++)
        {
            if (sources[i] != null)
                sources[i].close();
            sources[i] = null;
        }
    }

    private static final class Source
    {
        private static final long CHECKSUM_STOP_CHECK_BYTES = 1L << 20;

        private final V10SegmentSources owner;
        private final SSTableIndex index;
        private final List<SourceSegment> segments = new ArrayList<>();
        private int currentSegment;
        /** {@code null} if it isn't known which rows have a value, as an index without terms doesn't tell. */
        @Nullable
        private V10PresentRows presentRows;
        private long nextPresent = -1;
        private boolean docLengthsValidated;

        private Source(V10SegmentSources owner, SSTableIndex index)
        {
            this.owner = owner;
            this.index = index;
        }

        private void open()
        {
            presentRows = index.presentRows(new QueryContext(null));
            if (presentRows == null)
                return;
            Descriptor sstable = index.getSSTable().descriptor;
            for (Segment segment : index.getSegments())
                segments.add(new SourceSegment(owner, this, sstable, segment));
        }

        private void validateDocLengths(FileHandle docLengthsFile, Runnable checkpoint) throws IOException
        {
            if (docLengthsValidated)
                return;
            try (IndexInputReader input = IndexInputReader.create(docLengthsFile.createScanReader(V10RebuffererPageSource.SMALL_SCAN_BUFFER_BYTES)))
            {
                ChecksumIndexInput in = IndexFileUtils.getBufferedChecksumIndexInput(input, Version.JA);
                int footerLength = CodecUtil.footerLength();
                long footerPos = in.length() - footerLength;
                if (footerPos < 0)
                    throw new CorruptIndexException("misplaced codec footer (file truncated?): length=" + in.length()
                                                    + " but footerLength==" + footerLength, input);
                for (long pos = CHECKSUM_STOP_CHECK_BYTES; pos < footerPos; pos += CHECKSUM_STOP_CHECK_BYTES)
                {
                    checkpoint.run();
                    in.seek(pos);
                }
                checkpoint.run();
                in.seek(footerPos);
                SAICodecUtils.checkFooter(in);
            }
            docLengthsValidated = true;
        }

        private boolean mayHaveValue(long row)
        {
            if (presentRows == null)
                return true;
            if (nextPresent < row)
            {
                long next = presentRows.next(row);
                nextPresent = next < 0 ? Long.MAX_VALUE : next;
            }
            return nextPresent == row;
        }

        private SourceSegment segment(long row)
        {
            while (row > segments.get(currentSegment).segment.metadata.maxSSTableRowId)
                currentSegment++;
            SourceSegment segment = segments.get(currentSegment);
            segment.row = Math.toIntExact(row - segment.segment.metadata.segmentRowIdOffset);
            return segment;
        }

        private void close()
        {
            for (SourceSegment segment : segments)
                FileUtils.closeQuietly(segment.docLengths);
            FileUtils.closeQuietly(presentRows);
            index.release();
        }
    }

    public static final class SourceSegment
    {
        private static final int MAX_GAP = 1 << 24;

        private final V10SegmentSources owner;
        private final Source source;
        private final Descriptor sstable;
        private final Segment segment;
        private final int truncatedPrefixBytes;
        private int row;
        /** Where the rows that are copied are in the new segment. */
        private RowNumbers numbers = new RowNumbers();
        @Nullable
        private DocLengthsReader docLengths;

        private SourceSegment(V10SegmentSources owner, Source source, Descriptor sstable, Segment segment)
        {
            this.owner = owner;
            this.source = source;
            this.sstable = sstable;
            this.segment = segment;
            this.truncatedPrefixBytes = V10SegmentMeta.truncatedPrefixBytes(segment.metadata.componentMetadatas.getOptional(IndexComponentType.TERMS_DATA));
        }

        public int truncatedPrefixBytes()
        {
            return truncatedPrefixBytes;
        }

        public Descriptor sstable()
        {
            return sstable;
        }

        public void markReading()
        {
            owner.recordRead(sstable);
        }

        /**
         * @return the number of terms of the current row, of an index that supports BM25
         */
        public int docLength(Runnable checkpoint) throws IOException
        {
            markReading();
            if (docLengths == null)
            {
                FileHandle docLengthsFile = segment.indexFiles.getFile(IndexComponentType.DOC_LENGTHS);
                source.validateDocLengths(docLengthsFile, checkpoint);
                docLengths = new DocLengthsReader(docLengthsFile,
                                                  segment.metadata.componentMetadatas.get(IndexComponentType.DOC_LENGTHS),
                                                  Version.JA, true);
            }
            return docLengths.get(row);
        }

        /**
         * @return whether the current row is so far after the last one that is copied that the row numbers of all rows in
         * between would take too much memory at once
         */
        public boolean isAfterGap()
        {
            return !numbers.isEmpty() && row - numbers.endRow() > MAX_GAP;
        }

        /**
         * @return whether each row with a value has a term, of an index without an analyzer
         */
        public boolean hasAllValues()
        {
            return segment.metadata.totalTermCount == segment.metadata.numRows;
        }

        /**
         * Copies the terms of the current row once the new segment is written.
         *
         * @return the bytes that the row numbers can take, and a share of the dictionary, whose writer holds the start of
         * each block
         */
        public long copyTo(int newRow)
        {
            // consecutive numbers take no memory until a later one isn't, so all are counted
            int rows = numbers.isEmpty() ? 1 : row + 1 - numbers.endRow();
            numbers.set(row, newRow);
            long bytesPerRow = segment.metadata.componentMetadatas.get(IndexComponentType.TERMS_DATA).length / segment.metadata.numRows;
            return RowNumbers.MAX_BYTES_PER_ROW * rows + bytesPerRow;
        }

        public RowNumbers numbers()
        {
            return numbers;
        }

        public V10DictionaryReader openDictionary(IndexContext context) throws IOException
        {
            return V10OnDiskFormat.openDictionaryReader(context, segment.indexFiles, segment.metadata);
        }
    }
}
