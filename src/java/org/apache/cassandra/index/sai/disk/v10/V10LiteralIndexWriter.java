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
import java.util.Arrays;
import java.util.BitSet;
import javax.annotation.Nullable;
import javax.annotation.concurrent.NotThreadSafe;

import org.agrona.collections.Int2IntHashMap;
import org.apache.cassandra.index.sai.disk.PostingList;
import org.apache.cassandra.index.sai.disk.RAMStringIndexer;
import org.apache.cassandra.index.sai.disk.TermsIterator;
import org.apache.cassandra.index.sai.disk.format.IndexComponentType;
import org.apache.cassandra.index.sai.disk.format.IndexComponents;
import org.apache.cassandra.index.sai.disk.v1.SegmentMetadata;
import org.apache.cassandra.index.sai.disk.v1.SegmentMetadataBuilder;
import org.apache.cassandra.index.sai.disk.v1.trie.DocLengthsWriter;
import org.apache.cassandra.index.sai.disk.v10.dict.V10DictionaryWriter;
import org.apache.cassandra.index.sai.disk.v10.postings.V10PostingsWriter;
import org.apache.cassandra.schema.CompressionParams;
import org.apache.cassandra.utils.Throwables;
import org.apache.cassandra.utils.bytecomparable.ByteComparable;
import org.apache.cassandra.utils.bytecomparable.ByteSource;

/**
 * Writes a SAI format JA literal (string, bytes, composite, frozen) index segment using
 * {@link V10DictionaryWriter} and, only on BM25-eligible indexes, {@link DocLengthsWriter}.
 */
@NotThreadSafe
public final class V10LiteralIndexWriter implements Closeable
{
    private final V10DictionaryWriter dictionaryWriter;
    @Nullable
    private final DocLengthsWriter docLengthsWriter;
    private final ByteComparable.Version encodingVersion;
    private byte[] termScratch = new byte[256];
    private long postingsAdded;
    @Nullable
    private byte[] lastMergedTerm;
    @Nullable
    private byte[] encodedDocLengths;
    private int encodedDocLengthCount;
    @Nullable
    private Int2IntHashMap docLengthsMap;

    public V10LiteralIndexWriter(V10IndexOutputs outputs,
                                 boolean writeBM25Data,
                                 @Nullable CompressionParams compression,
                                 long expectedTermCount) throws IOException
    {
        IndexComponents.ForWrite components = outputs.components();
        this.encodingVersion = components.byteComparableVersionFor(IndexComponentType.TERMS_DATA);
        this.dictionaryWriter = new V10DictionaryWriter(outputs, false, writeBM25Data, 0, compression,
                                                        Integer.MAX_VALUE, expectedTermCount);
        DocLengthsWriter dlWriter = null;
        if (writeBM25Data)
        {
            try
            {
                dlWriter = new DocLengthsWriter(outputs.docLengthsOutput(), outputs.version());
            }
            catch (Throwable t)
            {
                Throwables.closeNonNullAndAddSuppressed(t, dictionaryWriter);
                throw t;
            }
        }
        this.docLengthsWriter = dlWriter;
    }

    public void setPresentRows(BitSet rows)
    {
        dictionaryWriter.setPresentRows(rows);
    }

    public void setTruncatedRows(@Nullable BitSet rows, int prefixBytes)
    {
        dictionaryWriter.setTruncatedRows(rows, prefixBytes);
    }

    public void setMaxInlineRows(int maxInlineRows)
    {
        dictionaryWriter.setMaxInlineRows(maxInlineRows);
    }

    public void setDocLengths(@Nullable Int2IntHashMap docLengths)
    {
        this.encodedDocLengths = null;
        this.encodedDocLengthCount = 0;
        if (docLengthsWriter == null || docLengths == null)
        {
            this.docLengthsMap = null;
            dictionaryWriter.setDocLengths(null);
            return;
        }
        byte[] encoded = V10PostingsWriter.tryEncodeDenseDocLengths(docLengths);
        if (encoded != null)
        {
            this.encodedDocLengths = encoded;
            this.encodedDocLengthCount = encoded.length;
            this.docLengthsMap = null;
            dictionaryWriter.setEncodedDocLengths(encoded, encoded.length);
        }
        else
        {
            this.docLengthsMap = docLengths;
            dictionaryWriter.setDocLengths(docLengths);
        }
    }

    public void setEncodedDocLengths(@Nullable byte[] denseNorms)
    {
        setEncodedDocLengths(denseNorms, denseNorms == null ? 0 : denseNorms.length);
    }

    public void setEncodedDocLengths(@Nullable byte[] denseNorms, int length)
    {
        this.docLengthsMap = null;
        if (docLengthsWriter == null || denseNorms == null)
        {
            this.encodedDocLengths = null;
            this.encodedDocLengthCount = 0;
            dictionaryWriter.setEncodedDocLengths(null, 0);
            return;
        }
        if (length < 0 || length > denseNorms.length)
            throw new IllegalArgumentException("Invalid encoded doc lengths length " + length + " for array length " + denseNorms.length);
        this.encodedDocLengths = denseNorms;
        this.encodedDocLengthCount = length;
        dictionaryWriter.setEncodedDocLengths(denseNorms, length);
    }

    public long lastListEndOffset()
    {
        return dictionaryWriter.lastListEndOffset();
    }

    /**
     * Adds one strictly ascending term slice with strictly ascending row IDs and optional BM25 frequencies.
     * If an {@link IOException} is thrown mid-term, the writer must be closed and discarded.
     */
    public void addTerm(byte[] term, int off, int len, int[] rowIds, @Nullable int[] freqs, int count) throws IOException
    {
        dictionaryWriter.addTerm(term, off, len, rowIds, freqs, count);
    }

    /**
     * Adds one strictly ascending term slice with strictly ascending row IDs, term frequencies, and
     * pre-encoded LEB128 position slices. If an {@link IOException} is thrown mid-term, the writer
     * must be closed and discarded.
     */
    public void addTerm(byte[] term,
                        int off,
                        int len,
                        int[] rowIds,
                        int[] freqs,
                        int count,
                        byte[] posBytes,
                        int[] posOffsets,
                        int[] posLengths) throws IOException
    {
        dictionaryWriter.addTerm(term, off, len, rowIds, freqs, count, posBytes, posOffsets, posLengths);
    }

    /**
     * Begins a strictly ascending term whose sorted row IDs are appended via {@link #addTermRows}
     * or {@link #addTermRowsWithPositions} and completed via {@link #finishTerm()}. If an
     * {@link IOException} is thrown mid-term, the writer must be closed and discarded.
     */
    public void startTerm(byte[] term, int off, int len)
    {
        dictionaryWriter.startTerm(term, off, len);
    }

    public void startTerm(byte[] term, int off, int len, boolean hasPositions)
    {
        dictionaryWriter.startTerm(term, off, len, hasPositions);
    }

    public void addTermRows(int[] rowIds, @Nullable int[] freqs, int from, int count) throws IOException
    {
        dictionaryWriter.addTermRows(rowIds, freqs, from, count);
    }

    public void addTermRowsWithPositions(int[] rowIds,
                                         int[] freqs,
                                         int from,
                                         int count,
                                         byte[] posBytes,
                                         int[] posOffsets,
                                         int[] posLengths) throws IOException
    {
        dictionaryWriter.addTermRowsWithPositions(rowIds, freqs, from, count, posBytes, posOffsets, posLengths);
    }

    public void startTermRow(int rowId, int freq) throws IOException
    {
        dictionaryWriter.startTermRow(rowId, freq);
    }

    public void addTermRowPositions(byte[] posBytes, int off, int len) throws IOException
    {
        dictionaryWriter.addTermRowPositions(posBytes, off, len);
    }

    public void finishTermRow() throws IOException
    {
        dictionaryWriter.finishTermRow();
    }

    public void finishTerm() throws IOException
    {
        dictionaryWriter.finishTerm();
    }

    public SegmentMetadata.ComponentMetadataMap writeAll(TermsIterator terms, @Nullable Int2IntHashMap docLengths) throws IOException
    {
        setDocLengths(docLengths);
        writeTerms(terms);
        return finish();
    }

    public SegmentMetadata.ComponentMetadataMap writeAll(TermsIterator terms,
                                                         @Nullable byte[] encodedDocLengths,
                                                         int docLengthCount) throws IOException
    {
        setEncodedDocLengths(encodedDocLengths, docLengthCount);
        writeTerms(terms);
        return finish();
    }

    private void writeTerms(TermsIterator terms) throws IOException
    {
        while (terms.hasNext())
        {
            ByteComparable term = terms.next();
            int len = readTermIntoScratch(term.asComparableBytes(encodingVersion));
            try (PostingList postings = terms.postings())
            {
                dictionaryWriter.add(termScratch, 0, len, postings);
            }
        }
    }

    /**
     * Streams sorted terms directly from a {@link RAMStringIndexer} without per-term {@code byte[]} copies.
     */
    public SegmentMetadata.ComponentMetadataMap writeAll(RAMStringIndexer indexer,
                                                         SegmentMetadataBuilder metadataBuilder,
                                                         @Nullable Int2IntHashMap docLengths) throws IOException
    {
        setDocLengths(docLengths);
        indexer.forEachSortedTerm((bytes, off, len, postings) -> {
            metadataBuilder.add(ByteComparable.preencoded(encodingVersion, bytes, off, len), postings.size());
            try (PostingList p = postings)
            {
                dictionaryWriter.add(bytes, off, len, p);
            }
        });
        return finish();
    }

    /**
     * @param terms at the first term
     */
    public SegmentMetadata.ComponentMetadataMap writeAll(V10TermsMerge terms,
                                                         SegmentMetadataBuilder metadataBuilder,
                                                         @Nullable Int2IntHashMap docLengths) throws IOException
    {
        setDocLengths(docLengths);
        do
        {
            byte[] term = terms.term();
            lastMergedTerm = term;
            long postingsBefore = dictionaryWriter.getPostingCount();
            dictionaryWriter.add(term, 0, term.length, terms.postings());
            metadataBuilder.add(ByteComparable.preencoded(encodingVersion, term),
                                Math.toIntExact(dictionaryWriter.getPostingCount() - postingsBefore));
        }
        while (terms.next());
        return finish();
    }

    /**
     * Completes the dictionary and, for BM25-enabled writers, writes the document lengths supplied
     * via {@link #setDocLengths(Int2IntHashMap)} or {@link #setEncodedDocLengths(byte[], int)}.
     */
    public SegmentMetadata.ComponentMetadataMap finish() throws IOException
    {
        if (docLengthsWriter != null && encodedDocLengths == null && docLengthsMap == null)
            throw new IllegalStateException("BM25 literal index writer requires document lengths before finish()");
        postingsAdded = dictionaryWriter.getPostingCount();
        SegmentMetadata.ComponentMetadataMap metadataMap = dictionaryWriter.complete();
        if (docLengthsWriter != null)
        {
            long docLengthsOffset = docLengthsWriter.getStartOffset();
            if (encodedDocLengths != null)
                docLengthsWriter.writeEncodedDocLengths(encodedDocLengths, encodedDocLengthCount);
            else
                docLengthsWriter.writeDocLengths(docLengthsMap);
            long docLengthsLength = docLengthsWriter.getFilePointer() - docLengthsOffset;
            metadataMap.put(IndexComponentType.DOC_LENGTHS, -1L, docLengthsOffset, docLengthsLength);
        }
        return metadataMap;
    }

    private int readTermIntoScratch(ByteSource source)
    {
        int len = 0;
        int b;
        while ((b = source.next()) != ByteSource.END_OF_STREAM)
        {
            if (len == termScratch.length)
                termScratch = Arrays.copyOf(termScratch, termScratch.length * 2);
            termScratch[len++] = (byte) b;
        }
        return len;
    }

    /**
     * @return the last term of the merge that was written
     */
    public byte[] lastTerm()
    {
        return lastMergedTerm;
    }

    public long getPostingsCount()
    {
        return postingsAdded;
    }

    @Override
    public void close() throws IOException
    {
        // the outputs stay open for the next segment
        dictionaryWriter.close();
    }
}
